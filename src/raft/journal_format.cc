#include "src/raft/journal_format.h"

#include "src/base/invariant.h"
#include "src/codec/crc32c.h"
#include "src/codec/envelope.h"
#include "src/codec/xxh3.h"
#include "src/raft/journal_internal.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <array>
#include <exception>
#include <limits>
#include <type_traits>
#include <utf8_range.h>
#include <utility>

namespace kwaque::raft {
namespace {
using detail::common_bytes;
using detail::entries_head_bytes;
using detail::entry_head_bytes;
using detail::holds;
using detail::journal_context;
using detail::padded;
using detail::voter_bytes;
using detail::wire_writer;
using kind = journal_record_kind;

codec::error at(errc code, codec::field_context c) noexcept {
    return detail::journal_error(code, c);
}
// A layout or an allocation refused by its owner.
codec::error refused(std::error_code reason, codec::field_context c) noexcept {
    return codec::detail::allocation_cost_error(reason, c, c.origin);
}

constexpr kind kind_of(const journal_file_header&) { return kind::file_header; }
constexpr kind kind_of(const group_summary&) { return kind::group_summary; }
constexpr kind kind_of(const hard_state_record&) { return kind::hard_state; }
constexpr kind kind_of(const snapshot_marker&) { return kind::snapshot_marker; }
constexpr kind kind_of(const group_compaction&) { return kind::compact; }
constexpr kind kind_of(const group_clean&) { return kind::clean; }
constexpr kind kind_of(const journal_seal&) { return kind::sealed; }
constexpr kind kind_of(const journal_footer&) { return kind::footer; }

kind kind_of(const journal_fixed_record& record) noexcept {
    return std::visit([](const auto& of) { return kind_of(of); }, record);
}
const group_configuration*
configuration_of(const journal_fixed_record& record) noexcept {
    if (const auto* summary = std::get_if<group_summary>(&record))
        return summary->configuration ? &*summary->configuration : nullptr;
    if (const auto* marker = std::get_if<snapshot_marker>(&record))
        return &marker->configuration;
    return nullptr;
}
std::size_t payload_bytes(const journal_fixed_record& record) noexcept {
    const auto* configuration = configuration_of(record);
    return detail::fixed_payload_bytes(kind_of(record))
           + (configuration ? configuration->members().size() * voter_bytes : 0);
}
entry_chain chain_of(const journal_fixed_record& record) noexcept {
    if (const auto* summary = std::get_if<group_summary>(&record))
        return summary->last_chain;
    if (const auto* marker = std::get_if<snapshot_marker>(&record))
        return marker->chain;
    if (const auto* compact = std::get_if<group_compaction>(&record))
        return compact->chain;
    return empty_chain;
}

const group_id* group_of(const journal_fixed_record& record) noexcept {
    return std::visit(
      [](const auto& value) -> const group_id* {
          if constexpr (requires { value.group; })
              return &value.group;
          else
              return nullptr;
      },
      record);
}

// What a value must be whatever file holds it.
bool valid(const voter_key& key) noexcept {
    return !key.broker.is_nil() && !key.replica.is_nil();
}
bool valid(const hard_state& state) noexcept {
    return state.term.value() != 0 && !state.replica.is_nil()
           && (!state.vote || valid(*state.vote));
}
bool valid(
  const journal_file_header& header,
  storage::storage_alignment alignment) noexcept {
    const auto unit = alignment.bytes().value();
    if (
      header.sequence == 0 || header.start_number == 0
      || header.capacity.value() == 0 || header.capacity.value() % unit != 0
      || header.predecessor.has_value() != (header.sequence > 1))
        return false;
    const auto& before = header.predecessor;
    return !before
           || (!before->file.is_nil() && before->sealed_end.value() != 0 && alignment.aligned(before->sealed_end) && before->header != codec::immutable_object_digest{codec::content_digest{}});
}
bool valid(const group_summary& value) noexcept {
    const auto first = value.first_index.value();
    const auto last = value.last_index.value();
    if (
      !valid(value.state) || first == 0 || last < first - 1
      || value.state.commit > value.last_index
      || value.last_term > value.state.term

      || value.snapshot.has_value() != value.configuration.has_value())
        return false;
    // Nothing stands before the first index of all, and something before every
    // other.
    const bool begins = first == 1;
    if (
      begins != (value.prior_term.value() == 0)
      || begins != (value.prior_chain == empty_chain))
        return false;
    if (last == first - 1) {
        if (
          value.last_term != value.prior_term
          || value.last_chain != value.prior_chain)
            return false;
    } else if (
      value.last_term.value() == 0 || value.last_chain == empty_chain) {
        return false;
    }
    // Entries leave a log only once a snapshot holds them.
    if (!value.snapshot) return begins;
    const auto& snapshot = *value.snapshot;
    return validate_snapshot_reference(snapshot).has_value()
           && snapshot.last_index <= value.state.commit
           && first - 1 <= snapshot.last_index.value()
           && value.prior_term <= snapshot.last_term
           && snapshot.last_term <= value.last_term
           && (snapshot.last_index != value.last_index
               || snapshot.last_term == value.last_term)
           && (first - 1 != snapshot.last_index.value()
               || value.prior_term == snapshot.last_term);
}
void put_vote(wire_writer& out, const std::optional<voter_key>& vote) noexcept {
    if (vote)
        detail::put_voter(out, *vote);
    else
        out.zeros(voter_bytes);
}
void put_snapshot(
  wire_writer& out, const std::optional<snapshot_reference>& of) noexcept {
    if (!of) {
        out.zeros(72);
        return;
    }
    out.number(of->last_index.value())
      .number(of->last_term.value())
      .number(of->file_count)
      .number(static_cast<std::uint32_t>(of->root_bytes.value()))
      .number(of->root_position)
      .digest(of->root_digest)
      .number(of->state_bytes.value());
}
void put_payload(
  wire_writer& out,
  const journal_fixed_record& record,
  const journal_file_context& file) noexcept {
    std::visit(
      [&]<typename T>(const T& value) {
          if constexpr (std::same_as<T, journal_file_header>) {
              out.id(file.owner.cluster())
                .id(file.owner.broker())
                .id(file.owner.device())
                .number(value.sequence)
                .number(
                  static_cast<std::uint32_t>(file.alignment.bytes().value()))
                .zeros(4)
                .number(value.capacity.value());
              if (value.predecessor)
                  out.id(value.predecessor->file)
                    .number(value.predecessor->sealed_end.value());
              else
                  out.zeros(24);
              out.number(value.start_number);
              if (value.predecessor)
                  out.digest(value.predecessor->header);
              else
                  out.zeros(codec::digest_slot_bytes);
          } else if constexpr (std::same_as<T, group_summary>) {
              detail::put_group(out, value.group);
              out.number(value.state.term.value());
              put_vote(out, value.state.vote);
              out.id(value.state.replica)
                .number(value.state.commit.value())
                .number(value.first_index.value())
                .number(value.last_index.value())
                .number(value.last_term.value())
                .number(value.prior_term.value())
                .digest(value.prior_chain);
              put_snapshot(out, value.snapshot);
          } else if constexpr (std::same_as<T, hard_state_record>) {
              detail::put_group(out, value.group);
              out.number(value.state.term.value());
              put_vote(out, value.state.vote);
              out.number(value.state.commit.value()).id(value.state.replica);
          } else if constexpr (std::same_as<T, snapshot_marker>) {
              detail::put_group(out, value.group);
              put_snapshot(out, value.snapshot);
              out.number(static_cast<std::uint16_t>(value.kind)).zeros(6);
          } else if constexpr (std::same_as<T, group_compaction>) {
              detail::put_group(out, value.group);
              out.number(value.index.value()).number(value.term.value());
          } else if constexpr (std::same_as<T, group_clean>) {
              detail::put_group(out, value.group);
              out.number(std::uint16_t{1}).zeros(6);
          } else if constexpr (std::same_as<T, journal_seal>) {
              out.number(value.successor_sequence)
                .digest(value.successor_header);
          } else {
              out.number(value.start_number);
          }
      },
      record);
    if (
      std::holds_alternative<group_summary>(record)
      || std::holds_alternative<snapshot_marker>(record)) {
        const auto* configuration = configuration_of(record);
        detail::put_configuration_head(out, configuration);
        if (configuration)
            for (const auto& member : configuration->members())
                detail::put_voter(out, member);
    }
}
void put_common(wire_writer& out, const detail::common_fields& of) noexcept {
    out.number(static_cast<std::uint16_t>(of.kind))
      .number(static_cast<std::uint16_t>(of.ends_write ? 1 : 0))
      .number(of.shard);
    if (of.file)
        out.id(*of.file);
    else
        out.zeros(journal_incarnation_id::width);
    out.number(of.position.value())
      .number(of.certified_end.value())
      .number(of.payload)
      .number(of.padding)
      .digest(of.chain);
}

// A record's envelope, common header and as much of its payload as `Payload`
// bytes.
template<std::size_t Payload>
struct record_prefix final {
    std::array<char, journal_record_overhead.value() + Payload> bytes;
    std::size_t size{0};
    [[nodiscard]] std::span<char> body() noexcept {
        return std::span<char>{bytes}.subspan(codec::envelope_prefix_bytes);
    }
    [[nodiscard]] std::span<const char> encoded() const noexcept {
        return std::span<const char>{bytes}.first(size);
    }
    // Writes the envelope of a body that goes on with `tail_bytes` of sum
    // `tail` and then the layout's padding.
    [[nodiscard]] codec::result<void> complete(
      const storage::aligned_envelope_layout& layout,
      std::uint32_t tail,
      std::size_t tail_bytes,
      const codec::limits& policy,
      codec::field_context c) {
        codec::crc32c sum;
        sum.extend(encoded().subspan(codec::envelope_prefix_bytes));
        if (tail_bytes != 0) sum.extend_checksum(tail, tail_bytes);
        sum.extend_zeroes(layout.padding_bytes().value());
        auto header = codec::encode_envelope_prefix(
          {detail::journal_family, layout.body_bytes(), sum.value(), 0},
          policy,
          {layout.body_bytes(), layout.encoded_bytes()},
          c);
        if (!header) return codec::failure(header.error());
        codec::complete_envelope_header_crc(*header);
        std::copy(header->begin(), header->end(), bytes.begin());
        return {};
    }
};
constexpr std::array<char, 4096> zeros{};
codec::result<void> append(
  bytes::fragmented_buffer_builder& out,
  std::span<const char> bytes,
  codec::field_context c) {
    if (auto done = out.append(bytes); !done)
        return codec::failure(refused(done.error(), c));
    return {};
}
codec::result<void> append_zeros(
  bytes::fragmented_buffer_builder& out,
  std::uint64_t count,
  codec::field_context c) {
    while (count != 0) {
        const auto part = std::min<std::uint64_t>(count, zeros.size());
        if (
          auto done = append(out, std::span<const char>{zeros}.first(part), c);
          !done)
            return done;
        count -= part;
    }
    return {};
}
codec::result<void> admits(
  const bytes::fragmented_buffer_builder& out,
  byte_count record,
  codec::field_context c) {
    if (out.finished()) return codec::failure(at(errc::closed, c));
    if (
      record.value()
      > out.config().max_total_bytes.value() - out.size().value())
        return codec::failure(at(errc::resource_exhausted, c));
    return {};
}

codec::result<std::optional<codec::immutable_object_digest>> append_fixed(
  bytes::fragmented_buffer_builder& out,
  const journal_fixed_record& record,
  const journal_file_context& file,
  runtime::file_position position,
  journal_stamps stamps,
  const codec::limits& policy) {
    const auto c = journal_context();
    const auto payload = payload_bytes(record);
    const auto* group = group_of(record);
    const auto layout = detail::record_layout(
      byte_count{codec::envelope_prefix_bytes},
      payload,
      file.alignment,
      position,
      stamps.ends_write,
      policy);
    if (!layout) return codec::failure(refused(layout.error(), c));
    const detail::common_fields common{
      .kind = kind_of(record),
      .ends_write = stamps.ends_write,
      .shard = file.owner.shard(),
      .file = file.file,
      .position = position,
      .certified_end = stamps.certified_end,
      .payload = static_cast<std::uint32_t>(payload),
      .padding = static_cast<std::uint32_t>(layout->padding_bytes().value()),
      .chain = chain_of(record)};
    if (
      file.owner.store_wide() || !holds(common, file.alignment)
      || !holds(record, file.alignment)
      || (group && !detail::belongs(*group, file.owner, file.ring_size)))
        return codec::failure(at(errc::invalid_argument, c));
    if (auto room = admits(out, layout->encoded_bytes(), c); !room)
        return codec::failure(room.error());
    record_prefix<detail::payload_bytes_max> prefix;
    wire_writer fields{prefix.body()};
    put_common(fields, common);
    put_payload(fields, record, file);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-RECORD-SIZE"},
      fields.size() == common_bytes + payload,
      "a journal record's fields are not its stated size");
    prefix.size = codec::envelope_prefix_bytes + fields.size();
    if (auto done = prefix.complete(*layout, 0, 0, policy, c); !done)
        return codec::failure(done.error());
    if (auto done = append(out, prefix.encoded(), c); !done)
        return codec::failure(done.error());
    if (
      auto done = append_zeros(out, layout->padding_bytes().value(), c); !done)
        return codec::failure(done.error());
    if (common.kind != kind::file_header) return std::nullopt;
    codec::xxh3_128_hasher whole;
    whole.update(prefix.bytes.data(), prefix.size);
    for (auto left = layout->padding_bytes().value(); left != 0;) {
        const auto part = std::min<std::uint64_t>(left, zeros.size());
        whole.update(zeros.data(), part);
        left -= part;
    }
    return codec::immutable_object_digest{std::move(whole).final()};
}

// Borrowed bytes of a buffer, in order.
class fragment_cursor final {
public:
    explicit fragment_cursor(const bytes::fragmented_buffer& of) noexcept
      : at_(of.begin())
      , end_(of.end()) {}
    // At most `most` bytes, and at least one while any are left.
    [[nodiscard]] std::span<const char> next(std::size_t most) noexcept {
        while (at_ != end_ && offset_ == (*at_).size()) {
            ++at_;
            offset_ = 0;
        }
        if (at_ == end_) return {};
        const auto fragment = *at_;
        const auto count = std::min(most, fragment.size() - offset_);
        const std::span<const char> part{fragment.data() + offset_, count};
        offset_ += count;
        return part;
    }
    void skip(std::size_t count) noexcept {
        while (count != 0) {
            const auto part = next(count);
            if (part.empty()) return;
            count -= part.size();
        }
    }

private:
    bytes::fragmented_buffer::const_iterator at_, end_;
    std::size_t offset_{0};
};

std::array<char, entry_head_bytes>
encoded_head(const journal_entry_head& head) noexcept {
    std::array<char, entry_head_bytes> raw;
    wire_writer{raw}
      .number(head.term.value())
      .number(static_cast<std::uint16_t>(head.kind))
      .zeros(2)
      .number(head.bytes);
    return raw;
}

// The chain over `count` entries from index `first` on, whose data `source`
// gives in turn, and the CRC of their encoding when `sum` is there.
template<typename Source>
seastar::future<codec::result<entry_chain>> fold(
  std::size_t count,
  log_index first,
  entry_chain chain,
  Source source,
  codec::crc32c* sum,
  codec::cooperative_work& work,
  codec::field_context c) {
    const auto anchor = detail::journal_error(
      errc::success, c, journal_field::entry_data);
    const auto quantum = static_cast<std::size_t>(
      work.byte_quantum().value() / 2);
    if (quantum == 0) co_return codec::failure(at(errc::resource_exhausted, c));
    for (std::size_t ordinal = 0; ordinal != count; ++ordinal) {
        if (
          auto ready = co_await work.admit(
            byte_count{128}, item_count{2}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        const journal_entry_head head = source.head(ordinal);
        const auto raw = encoded_head(head);
        std::array<char, 8> index;
        seastar::write_le<std::uint64_t>(index.data(), first.value() + ordinal);
        const auto before = chain.bytes();
        codec::xxh3_128_hasher next;
        next.update(before.data(), before.size())
          .update(index.data(), index.size())
          .update(raw.data(), raw.size());
        if (sum) sum->extend(std::span<const char>{raw});
        for (std::size_t left = head.bytes; left != 0;) {
            const auto part = source.data().next(std::min(left, quantum));
            KWAQUE_INVARIANT(
              invariant_id{"KQ-JOURNAL-ENTRY-BYTES"},
              !part.empty(),
              "an entry has fewer bytes than its head states");
            if (
              auto ready = co_await work.admit(
                byte_count{part.size() * (sum ? 2U : 1U)},
                item_count{1},
                anchor);
              !ready)
                co_return codec::failure(ready.error());
            if (auto ready = work.poll(anchor); !ready)
                co_return codec::failure(ready.error());
            next.update(part.data(), part.size());
            if (sum) sum->extend(part);
            left -= part.size();
        }
        if (sum) sum->extend_zeroes(padded(head.bytes) - head.bytes);
        chain = entry_chain{std::move(next).final()};
    }
    co_return chain;
}
struct view_source final {
    std::span<const journal_entry_view> entries;
    std::optional<fragment_cursor> cursor{};
    [[nodiscard]] journal_entry_head head(std::size_t ordinal) {
        const auto& entry = entries[ordinal];
        cursor.emplace(*entry.data);
        return {
          entry.term,
          entry.kind,
          static_cast<std::uint32_t>(entry.data->size().value())};
    }
    fragment_cursor& data() { return *cursor; }
};
struct decoded_source final {
    std::span<const journal_entry_place> entries;
    fragment_cursor cursor;
    std::uint64_t at{0};
    [[nodiscard]] journal_entry_head head(std::size_t ordinal) {
        const auto& entry = entries[ordinal];
        cursor.skip(entry.offset - at);
        at = std::uint64_t{entry.offset} + entry.head.bytes;
        return entry.head;
    }
    fragment_cursor& data() { return cursor; }
};

// A configuration entry's data in one piece; empty when it is too long for one.
class configuration_bytes final {
public:
    [[nodiscard]] std::span<const char>
    of(const bytes::fragmented_buffer& data) noexcept {
        if (data.size().value() > raw_.size()) return {};
        std::size_t size = 0;
        for (const auto part : data) {
            std::copy_n(part.data(), part.size(), raw_.begin() + size);
            size += part.size();
        }
        return std::span<const char>{raw_}.first(size);
    }

private:
    std::array<char, detail::configuration_entry_bytes_max> raw_;
};

bool is_configuration(
  const bytes::fragmented_buffer& data, codec::field_context c) noexcept {
    configuration_bytes raw;
    return detail::check_configuration_entry(raw.of(data), c).has_value();
}

// The entries' encoded size, or invalid_argument.
codec::result<std::size_t> entries_payload(
  std::span<const journal_entry_view> entries,
  codec::field_context c) noexcept {
    if (entries.empty() || entries.size() > journal_record_entries_max)
        return codec::failure(at(errc::invalid_argument, c));
    std::uint64_t total = entries_head_bytes;
    log_term before;
    for (const auto& entry : entries) {
        if (
          !entry.data || entry.data->size() > journal_command_bytes_max
          || entry.term < before
          || !holds(
            {entry.term,
             entry.kind,
             static_cast<std::uint32_t>(entry.data->size().value())}))
            return codec::failure(at(errc::invalid_argument, c));
        before = entry.term;
        total += entry_head_bytes + padded(entry.data->size().value());
    }
    if (total > journal_payload_bytes_max.value())
        return codec::failure(at(errc::out_of_range, c));
    return total;
}
} // namespace

bool is_sound(const group_summary& of) noexcept { return valid(of); }

namespace detail {
static_assert(
  journal_entries_record_bytes
  == journal_record_overhead.value() + entries_head_bytes);
static_assert(
  journal_entry_bytes(9)
  == detail::entry_head_bytes + padded(std::uint64_t{9}));
static_assert(
  journal_file_header_bytes.value()
  == journal_record_overhead.value() + fixed_payload_bytes(kind::file_header));
static_assert(
  journal_summary_bytes_max.value()
  == journal_record_overhead.value() + payload_bytes_max);

bool holds(
  const common_fields& of, storage::storage_alignment alignment) noexcept {
    if (of.kind == kind::operator_request)
        return !of.ends_write && of.shard == storage::local_store_shard
               && !of.file && of.position.value() == 0
               && of.certified_end.value() == 0 && of.chain == empty_chain;
    // Nothing certifies past its own place, so a file's first write certifies
    // nothing.
    if (
      !of.file || of.file->is_nil() || !alignment.aligned(of.certified_end)
      || of.certified_end > of.position)
        return false;
    // A file's first record is its header, or a seal over it once the file has
    // been given back.
    const bool first = of.position.value() == 0;
    const bool alone = of.ends_write && alignment.aligned(of.position);
    switch (of.kind) {
    case kind::file_header:
        return first && of.chain == empty_chain;
    case kind::sealed:
        return alone && of.chain == empty_chain;
    case kind::footer:
        return !first && alone && of.chain == empty_chain;
    case kind::hard_state:
    case kind::clean:
        return !first && of.chain == empty_chain;
    case kind::entries:
    case kind::snapshot_marker:
    case kind::compact:
        return !first && of.chain != empty_chain;
    case kind::group_summary:
        // In the file's first write alone, which proves nothing durable.
        return !first && of.certified_end.value() == 0;
    case kind::operator_request:
        break;
    }
    return false;
}
bool holds(
  const journal_fixed_record& record,
  storage::storage_alignment alignment) noexcept {
    return std::visit(
      [alignment]<typename T>(const T& value) {
          if constexpr (std::same_as<T, journal_file_header>)
              return valid(value, alignment);
          else if constexpr (std::same_as<T, group_summary>)
              return valid(value);
          else if constexpr (std::same_as<T, hard_state_record>)
              return valid(value.state);
          else if constexpr (std::same_as<T, snapshot_marker>)
              return (value.kind == snapshot_marker_kind::taken
                      || value.kind == snapshot_marker_kind::installed)
                     && validate_snapshot_reference(value.snapshot).has_value();
          else if constexpr (std::same_as<T, group_compaction>)
              return value.index.value() != 0 && value.term.value() != 0;
          else if constexpr (std::same_as<T, journal_seal>)
              return value.successor_sequence > 1;
          else if constexpr (std::same_as<T, journal_footer>)
              return value.start_number != 0;
          else
              return true;
      },
      record);
}
bool holds(const journal_entry_head& head) noexcept {
    if (head.term.value() == 0) return false;
    switch (head.kind) {
    case entry_kind::command:
        return head.bytes >= journal_command_bytes_min.value()
               && head.bytes <= journal_command_bytes_max.value();
    case entry_kind::configuration:
        return head.bytes >= configuration_head_bytes + voter_bytes
               && head.bytes <= configuration_head_bytes
                                  + configuration_members_max * voter_bytes
               && (head.bytes - configuration_head_bytes) % voter_bytes == 0;
    case entry_kind::no_op:
        return head.bytes == 0;
    }
    return false;
}
codec::result<void> check_configuration_entry(
  std::span<const char> data, codec::field_context c) noexcept {
    wire_reader in{
      data, c, static_cast<std::uint16_t>(journal_field::configuration)};
    in.require(data.size() >= configuration_head_bytes, 0);
    if (auto sound = in.outcome(); !sound) return sound;
    const auto head = read_configuration_head(in);
    in.require(
      data.size() == configuration_head_bytes + head.members() * voter_bytes,
      configuration_head_bytes);
    if (auto sound = in.outcome(); !sound) return sound;
    std::array<voter_key, configuration_members_max> keys;
    const auto members = std::span<voter_key>{keys}.first(head.members());
    for (auto& key : members)
        key = detail::read_voter(in);
    in.require(
      group_configuration::valid(
        members, head.voters, head.outgoing, head.learners, head.auto_leave),
      members.size() * voter_bytes);
    return in.outcome();
}
bool holds(const operator_request& request) noexcept {
    const auto action = static_cast<std::uint16_t>(request.action);
    return !request.request.is_nil() && action >= 1 && action <= 3
           && std::holds_alternative<storage::device_store_id>(request.target)
                == (request.action == operator_action::quarantine_device)
           && std::visit(
             [](const auto& id) { return !id.is_nil(); }, request.target)
           && request.reason.size() <= operator_reason_bytes_max
           && utf8_range_IsValid(request.reason.data(), request.reason.size())
                != 0;
}
result<storage::aligned_envelope_layout> record_layout(
  byte_count header,
  std::uint64_t payload,
  storage::storage_alignment alignment,
  runtime::file_position position,
  bool ends_write,
  const codec::limits& policy) noexcept {
    const auto layout = storage::aligned_envelope_layout::make(
      {header, byte_count{common_bytes}, byte_count{payload}},
      position,
      ends_write ? storage::envelope_placement::ends_span
                 : storage::envelope_placement::continues,
      alignment,
      policy,
      record_limits);
    if (!layout) return layout;
    if (const auto extent = layout->at(position); !extent)
        return failure(extent.error());
    return layout;
}
} // namespace detail

codec::result<byte_count> journal_record_bytes(
  const journal_fixed_record& record,
  const journal_file_context& file,
  runtime::file_position position,
  bool ends_write) noexcept {
    const auto layout = detail::record_layout(
      byte_count{codec::envelope_prefix_bytes},
      payload_bytes(record),
      file.alignment,
      position,
      ends_write,
      codec::limits::defaults());
    if (!layout)
        return codec::failure(refused(layout.error(), journal_context()));
    return layout->encoded_bytes();
}
codec::result<byte_count> journal_entries_bytes(
  std::span<const journal_entry_view> entries,
  const journal_file_context& file,
  runtime::file_position position,
  bool ends_write) noexcept {
    const auto c = journal_context();
    const auto payload = entries_payload(entries, c);
    if (!payload) return codec::failure(payload.error());
    const auto layout = detail::record_layout(
      byte_count{codec::envelope_prefix_bytes},
      *payload,
      file.alignment,
      position,
      ends_write,
      codec::limits::defaults());
    if (!layout) return codec::failure(refused(layout.error(), c));
    return layout->encoded_bytes();
}

codec::result<void> append_journal_record(
  bytes::fragmented_buffer_builder& out,
  const journal_fixed_record& record,
  const journal_file_context& file,
  runtime::file_position position,
  journal_stamps stamps,
  const codec::limits& policy) {
    const auto done = append_fixed(out, record, file, position, stamps, policy);
    if (!done) return codec::failure(done.error());
    return {};
}
codec::result<codec::immutable_object_digest> append_journal_file_header(
  bytes::fragmented_buffer_builder& out,
  const journal_file_header& header,
  const journal_file_context& file,
  runtime::file_position position,
  journal_stamps stamps,
  const codec::limits& policy) {
    const auto done = append_fixed(out, header, file, position, stamps, policy);
    if (!done) return codec::failure(done.error());
    return **done;
}

seastar::future<codec::result<entry_chain>> append_journal_entries(
  bytes::fragmented_buffer_builder& out,
  group_id group,
  log_index first,
  entry_chain previous,
  std::span<const journal_entry_view> entries,
  journal_file_context file,
  runtime::file_position position,
  journal_stamps stamps,
  codec::cooperative_work& work) {
    const auto c = journal_context();
    const auto anchor = detail::journal_error(
      errc::success, c, journal_field::entry_data);
    const auto payload = entries_payload(entries, c);
    if (!payload) co_return codec::failure(payload.error());
    if (
      first.value() == 0
      || entries.size() - 1
           > std::numeric_limits<std::uint64_t>::max() - first.value()
      || (first.value() == 1) != (previous == empty_chain)
      || file.owner.store_wide()
      || !detail::belongs(group, file.owner, file.ring_size))
        co_return codec::failure(at(errc::invalid_argument, c));
    const auto layout = detail::record_layout(
      byte_count{codec::envelope_prefix_bytes},
      *payload,
      file.alignment,
      position,
      stamps.ends_write,
      work.policy());
    if (!layout) co_return codec::failure(refused(layout.error(), c));
    detail::common_fields common{
      .kind = kind::entries,
      .ends_write = stamps.ends_write,
      .shard = file.owner.shard(),
      .file = file.file,
      .position = position,
      .certified_end = stamps.certified_end,
      .payload = static_cast<std::uint32_t>(*payload),
      .padding = static_cast<std::uint32_t>(layout->padding_bytes().value())};
    if (auto room = admits(out, layout->encoded_bytes(), c); !room)
        co_return codec::failure(room.error());

    for (const auto& entry : entries) {
        if (entry.kind != entry_kind::configuration) continue;
        if (
          auto ready = co_await detail::admit_fields(
            work, entry.data->size().value(), anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (!is_configuration(*entry.data, c))
            co_return codec::failure(at(errc::invalid_argument, c));
    }

    codec::crc32c sum;
    const auto chain = co_await fold(
      entries.size(),
      first,
      previous,
      view_source{entries, std::nullopt},
      &sum,
      work,
      c);
    if (!chain) co_return codec::failure(chain.error());

    common.chain = *chain;
    if (!holds(common, file.alignment))
        co_return codec::failure(at(errc::invalid_argument, c));

    record_prefix<entries_head_bytes> prefix{};
    wire_writer fields{prefix.body()};
    put_common(fields, common);
    detail::put_group(fields, group);
    fields.number(first.value())
      .number(static_cast<std::uint32_t>(entries.size()))
      .zeros(4);
    prefix.size = codec::envelope_prefix_bytes + fields.size();
    if (
      auto done = prefix.complete(
        *layout, sum.value(), *payload - entries_head_bytes, work.policy(), c);
      !done)
        co_return codec::failure(done.error());

    if (auto ready = work.poll(anchor); !ready)
        co_return codec::failure(ready.error());
    if (auto done = append(out, prefix.encoded(), c); !done)
        co_return codec::failure(done.error());
    const auto quantum = static_cast<std::size_t>(
      work.byte_quantum().value() / 2);
    for (const auto& entry : entries) {
        const auto size = entry.data->size().value();
        if (
          auto ready = co_await work.admit(
            byte_count{64}, item_count{3}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        const auto head = encoded_head(
          {entry.term, entry.kind, static_cast<std::uint32_t>(size)});
        if (auto done = append(out, head, c); !done)
            co_return codec::failure(done.error());
        fragment_cursor from{*entry.data};
        for (auto left = size; left != 0;) {
            const auto part = from.next(std::min<std::size_t>(left, quantum));
            if (
              auto ready = co_await work.admit(
                byte_count{2 * part.size()}, item_count{1}, anchor);
              !ready)
                co_return codec::failure(ready.error());
            if (auto ready = work.poll(anchor); !ready)
                co_return codec::failure(ready.error());
            if (auto done = append(out, part, c); !done)
                co_return codec::failure(done.error());
            left -= part.size();
        }
        if (auto done = append_zeros(out, padded(size) - size, c); !done)
            co_return codec::failure(done.error());
    }
    if (
      auto done = append_zeros(out, layout->padding_bytes().value(), c); !done)
        co_return codec::failure(done.error());
    co_return *chain;
}

seastar::future<codec::result<entry_chain>> fold_journal_entries(
  const journal_entries& entries,
  std::size_t ordinal,
  std::size_t count,
  entry_chain previous,
  codec::cooperative_work& work) {
    const auto c = journal_context();
    const auto places = entries.entries();
    if (ordinal > places.size() || count > places.size() - ordinal)
        return seastar::make_ready_future<codec::result<entry_chain>>(
          codec::failure(at(errc::invalid_argument, c)));
    return fold(
      count,
      log_index{entries.first_index().value() + ordinal},
      previous,
      decoded_source{
        places.subspan(ordinal, count),
        fragment_cursor{detail::journal_entries_access::encoded(entries)}},
      nullptr,
      work,
      c);
}

seastar::future<codec::result<entry_chain>> fold_journal_entries(
  std::span<const journal_entry_view> entries,
  log_index first,
  entry_chain previous,
  codec::cooperative_work& work) {
    return fold(
      entries.size(),
      first,
      previous,
      view_source{entries, std::nullopt},
      nullptr,
      work,
      journal_context());
}

codec::result<bytes::fragmented_buffer>
encode_configuration_entry(const group_configuration& configuration) {
    std::array<char, detail::configuration_entry_bytes_max> raw;
    wire_writer fields{raw};
    detail::put_configuration_head(fields, &configuration);
    for (const auto& member : configuration.members())
        detail::put_voter(fields, member);
    auto encoded = bytes::fragmented_buffer::copy_of(
      std::span<const char>{raw}.first(fields.size()));
    if (!encoded)
        return codec::failure(refused(encoded.error(), journal_context()));
    return std::move(*encoded);
}
codec::result<group_configuration>
decode_configuration_entry(const bytes::fragmented_buffer& data) {
    const auto c = journal_context();
    configuration_bytes raw;
    const auto bytes = raw.of(data);
    if (auto sound = detail::check_configuration_entry(bytes, c); !sound)
        return codec::failure(sound.error());
    detail::wire_reader in{
      bytes, c, static_cast<std::uint16_t>(journal_field::configuration)};
    const auto head = detail::read_configuration_head(in);
    std::vector<voter_key> members;
    members.reserve(head.members());
    auto made = detail::read_members(in, head, std::move(members));
    KWAQUE_INVARIANT(
      invariant_id{"KQ-JOURNAL-CONFIGURATION"},
      made.has_value(),
      "a checked configuration could not be made");
    return std::move(*made);
}

codec::result<bytes::fragmented_buffer> encode_operator_request(
  const operator_request& request,
  const storage::local_store_context& owner,
  const codec::limits& policy) {
    const auto c = journal_context();
    if (!owner.store_wide() || !holds(request))
        return codec::failure(at(errc::invalid_argument, c));
    const auto reason = padded(sizeof(std::uint16_t) + request.reason.size());
    const auto payload = detail::request_fixed_bytes + reason;
    const auto alignment = storage::storage_alignment::make(
      byte_count{storage::minimum_storage_alignment_bytes});
    const auto layout = detail::record_layout(
      byte_count{codec::envelope_prefix_bytes},
      payload,
      alignment.value(),
      runtime::file_position{0},
      false,
      policy);
    if (!layout) return codec::failure(refused(layout.error(), c));
    record_prefix<
      detail::request_fixed_bytes + detail::request_reason_bytes_max>
      prefix;
    wire_writer fields{prefix.body()};
    put_common(
      fields,
      {.kind = kind::operator_request,
       .ends_write = false,
       .shard = owner.shard(),
       .file = std::nullopt,
       .position = runtime::file_position{0},
       .certified_end = runtime::file_position{0},
       .payload = static_cast<std::uint32_t>(payload),
       .padding = 0});
    fields.id(owner.cluster())
      .id(owner.broker())
      .id(owner.device())
      .id(request.request)
      .number(static_cast<std::uint16_t>(request.action))
      .zeros(6);
    std::visit([&fields](const auto& id) { fields.id(id); }, request.target);
    fields.number(request.created_at.unix_nanoseconds())
      .number(static_cast<std::uint16_t>(request.reason.size()))
      .text(request.reason)
      .zeros(reason - sizeof(std::uint16_t) - request.reason.size());
    prefix.size = codec::envelope_prefix_bytes + fields.size();
    if (auto done = prefix.complete(*layout, 0, 0, policy, c); !done)
        return codec::failure(done.error());
    auto encoded = bytes::fragmented_buffer::copy_of(prefix.encoded());
    if (!encoded) return codec::failure(refused(encoded.error(), c));
    return std::move(*encoded);
}
} // namespace kwaque::raft
