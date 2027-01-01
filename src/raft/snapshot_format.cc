#include "src/raft/snapshot_format.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/codec/envelope_decode.h"
#include "src/codec/limits.h"
#include "src/raft/journal_wire.h"
#include "src/storage/format_internal.h"
#include "src/storage/format_size.h"
#include "src/storage/page_internal.h"

#include <seastar/core/coroutine.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <optional>
#include <span>
#include <utility>

namespace kwaque::raft {
namespace {
using detail::configuration_head_bytes;
using detail::voter_bytes;
using detail::wire_reader;
using detail::wire_writer;

constexpr auto family = codec::format_family::metadata_snapshot;
constexpr std::size_t head_bytes = 88;
constexpr std::size_t reference_bytes = 48;
static_assert(
  codec::envelope_prefix_bytes + head_bytes == snapshot_page_overhead.value());

codec::field_context snapshot_context(codec::field_context c = {}) noexcept {
    c.family = static_cast<std::uint16_t>(family);
    return c;
}
codec::error at(
  errc code,
  codec::field_context c,
  snapshot_field field = snapshot_field::head) noexcept {
    return codec::error{
      code, c.family, static_cast<std::uint16_t>(field), c.origin};
}
wire_reader reader(
  std::span<const char> bytes,
  codec::field_context c,
  snapshot_field field) noexcept {
    return wire_reader{bytes, c, static_cast<std::uint16_t>(field)};
}

bool holds(const snapshot_identity& of) noexcept {
    return of.last_index.value() != 0 && of.last_term.value() != 0
           && of.chain != empty_chain && is_valid(of.group);
}
bool holds(const snapshot_place& of) noexcept {
    return of.file < snapshot_files_max && of.page < snapshot_file_pages_max;
}
bool holds(const snapshot_page_head& of, std::uint64_t bytes) noexcept {
    const auto objects = static_cast<std::uint16_t>(of.objects);
    if (
      objects <= static_cast<std::uint16_t>(snapshot_class::root)
      || objects > static_cast<std::uint16_t>(snapshot_class::catalog_rows)
      || !holds(of.place) || of.count == 0
      || of.first > std::numeric_limits<std::uint64_t>::max() - of.count)
        return false;
    const bool state = of.objects == snapshot_class::group_state;
    if (
      state != (of.place == snapshot_place{})
      || (state && (of.count != 1 || of.first != 0)))
        return false;
    const std::uint64_t count{of.count};
    // An object of its own length is stated by eight bytes and ends on eight.
    return of.width != 0 ? bytes == count * of.width
                         : bytes % 8 == 0 && bytes / 8 >= count;
}
bool holds(const snapshot_file_reference& of) noexcept {
    const auto bytes = of.bytes.value();
    return of.pages != 0 && of.pages <= snapshot_file_pages_max
           && bytes % snapshot_page_unit.value() == 0
           && bytes >= of.pages * snapshot_page_unit.value()
           && bytes <= of.pages * snapshot_page_bytes_max.value();
}
// What names a root of `bytes`, if its files can be those of one.
std::optional<snapshot_reference> reference_of(
  log_index last_index,
  log_term last_term,
  std::span<const snapshot_file_reference> files,
  byte_count bytes,
  codec::immutable_object_digest digest) noexcept {
    if (files.empty()) return std::nullopt;
    std::uint64_t state = 0;
    for (const auto& file : files) {
        if (!holds(file)) return std::nullopt;
        state += file.bytes.value();
    }
    const auto& last = files.back();
    if (last.bytes < bytes) return std::nullopt;
    // The other pages of its file are before it, and nothing else. A group's
    // state is the first page of the first file, so no root stands there.
    const auto pages = last.pages - 1U;
    if (files.size() == 1 && pages == 0) return std::nullopt;
    const auto before = last.bytes.value() - bytes.value();
    if (
      before < pages * snapshot_page_unit.value()
      || before > pages * snapshot_page_bytes_max.value())
        return std::nullopt;
    return snapshot_reference{
      .last_index = last_index,
      .last_term = last_term,
      .file_count = static_cast<std::uint32_t>(files.size()),
      .root_bytes = bytes,
      .root_position = before,
      .root_digest = digest,
      .state_bytes = byte_count{state}};
}

result<storage::aligned_envelope_layout>
page_layout(std::uint64_t objects, const codec::limits& policy) {
    const auto unit = storage::storage_alignment::make(snapshot_page_unit);
    if (!unit) return failure(unit.error());
    return storage::aligned_envelope_layout::make(
      {byte_count{codec::envelope_prefix_bytes},
       byte_count{head_bytes},
       byte_count{objects}},
      *unit,
      policy,
      storage::detail::page_limits);
}
void put_head(
  wire_writer& out,
  const snapshot_identity& snapshot,
  const snapshot_page_head& head,
  byte_count padding) noexcept {
    out.number(static_cast<std::uint16_t>(head.objects))
      .number(std::uint16_t{1});
    detail::put_group(out, snapshot.group);
    out.number(static_cast<std::uint32_t>(padding.value()))
      .digest(snapshot.chain)
      .number(snapshot.last_index.value())
      .number(snapshot.last_term.value())
      .number(head.place.file)
      .number(head.place.page)
      .number(head.count)
      .number(head.width)
      .number(head.first);
}
struct read_page final {
    snapshot_identity snapshot;
    snapshot_page_head head;
    // The page's bytes after its head, without the padding.
    byte_count objects;
    byte_count padding;
};
codec::result<read_page> read_head(
  std::span<const char> bytes,
  byte_count body,
  const codec::limits& policy,
  codec::field_context c) {
    auto in = reader(bytes, c, snapshot_field::head);
    read_page page{
      .snapshot
      = {.group = {}, .last_index = {}, .last_term = {}, .chain = empty_chain},
      .head = {},
      .objects = {},
      .padding = {}};
    page.head.objects = static_cast<snapshot_class>(
      in.code(static_cast<std::uint16_t>(snapshot_class::catalog_rows)));
    // The version of the objects' own layout.
    static_cast<void>(in.code(1));
    page.snapshot.group = detail::read_group(in);
    page.padding = byte_count{in.number<std::uint32_t>()};
    page.snapshot.chain = in.digest<entry_chain>();
    page.snapshot.last_index = log_index{in.number<std::uint64_t>()};
    page.snapshot.last_term = log_term{in.number<std::uint64_t>()};
    page.head.place.file = in.number<std::uint32_t>();
    page.head.place.page = in.number<std::uint32_t>();
    page.head.count = in.number<std::uint32_t>();
    page.head.width = in.number<std::uint32_t>();
    page.head.first = in.number<std::uint64_t>();
    in.require(
      holds(page.snapshot) && holds(page.head.place)
        && body.value() >= head_bytes + page.padding.value(),
      head_bytes);
    if (auto sound = in.outcome(); !sound) return codec::failure(sound.error());
    page.objects = byte_count{body.value() - head_bytes - page.padding.value()};
    const auto layout = page_layout(page.objects.value(), policy);
    if (!layout || layout->padding_bytes() != page.padding)
        return codec::failure(
          at(errc::malformed_data, c, snapshot_field::padding));
    return page;
}

struct page_reader final {
    snapshot_identity snapshot;
    snapshot_place place;
    std::uint64_t start;
    codec::decode_budget original;

    seastar::future<codec::result<decoded_snapshot_page>> operator()(
      bytes::fragmented_buffer_parser& input,
      codec::field_context c,
      codec::input_boundary,
      codec::decode_budget memory,
      codec::cooperative_work& work) const {
        // One value has one encoding: nothing stands between the envelope's own
        // head and the page's.
        if (c.origin - start != codec::envelope_prefix_bytes)
            co_return codec::failure(at(errc::unsupported_format, c));
        std::array<char, head_bytes> raw{};
        if (
          auto read = co_await storage::detail::read_fixed(input, raw, work, c);
          !read)
            co_return codec::failure(read.error());
        const auto page = read_head(raw, input.total_bytes(), work.policy(), c);
        if (!page) co_return codec::failure(page.error());
        const bool root = page->head.objects == snapshot_class::root;
        if (!root && !holds(page->head, page->objects.value()))
            co_return codec::failure(at(errc::malformed_data, c));
        if (root || page->snapshot != snapshot || page->head.place != place)
            co_return codec::failure(at(errc::wrong_context, c));
        auto here = c;
        here.origin += head_bytes;
        if (
          auto room = codec::detail::admit_envelope_child(
            input, page->objects, page->objects, memory, work.policy(), here);
          !room)
            co_return codec::failure(room.error());
        auto objects = input.read_buffer(page->objects);
        if (!objects)
            co_return codec::failure(
              codec::detail::allocation_cost_error(
                objects.error(), here, here.origin));
        auto padding = c;
        padding.field = static_cast<std::uint16_t>(snapshot_field::padding);
        if (
          auto zeros = co_await storage::detail::read_padding(
            input, page->padding, work, padding);
          !zeros)
            co_return codec::failure(zeros.error());
        const auto cost = objects->allocation_cost(original.charge);
        const auto remaining = cost
                                 ? codec::detail::consume_decode_budget(
                                     work.policy(),
                                     original,
                                     {},
                                     cost->descriptors,
                                     here,
                                     here.origin)
                                 : codec::failure(at(errc::malformed_data, c));
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SNAPSHOT-RETAINED"},
          remaining.has_value(),
          "a page exceeds its admitted metadata");
        co_return decoded_snapshot_page{
          page->head, std::move(*objects), *remaining};
    }
};

struct root_reader final {
    group_id group;
    std::optional<entry_chain> chain;
    snapshot_reference expected;
    std::uint64_t start;
    codec::decode_budget original;

    seastar::future<codec::result<decoded_snapshot_root>> operator()(
      bytes::fragmented_buffer_parser& input,
      codec::field_context c,
      codec::input_boundary,
      codec::decode_budget memory,
      codec::cooperative_work& work) const {
        const auto anchor = at(errc::success, c);
        // One value has one encoding: nothing stands between the envelope's own
        // head and the page's.
        if (c.origin - start != codec::envelope_prefix_bytes)
            co_return codec::failure(at(errc::unsupported_format, c));
        std::array<char, head_bytes> raw{};
        if (
          auto read = co_await storage::detail::read_fixed(input, raw, work, c);
          !read)
            co_return codec::failure(read.error());
        const auto page = read_head(raw, input.total_bytes(), work.policy(), c);
        if (!page) co_return codec::failure(page.error());
        const auto files = page->head.count;
        if (
          page->head.objects == snapshot_class::root
          && (page->head.width != reference_bytes || page->head.first != 0 || files == 0 || files > snapshot_files_max || page->head.place.file != files - 1U || page->objects.value() < configuration_head_bytes))
            co_return codec::failure(at(errc::malformed_data, c));
        if (
          page->head.objects != snapshot_class::root
          || page->snapshot.group != group
          || page->snapshot.last_index != expected.last_index
          || page->snapshot.last_term != expected.last_term
          || (chain && page->snapshot.chain != *chain))
            co_return codec::failure(at(errc::wrong_context, c));

        auto here = c;
        here.origin += head_bytes;
        std::array<char, configuration_head_bytes> counts{};
        if (
          auto read = co_await storage::detail::read_fixed(
            input, counts, work, here);
          !read)
            co_return codec::failure(read.error());
        auto heads = reader(counts, here, snapshot_field::configuration);
        const auto head = detail::read_configuration_head(heads);
        const auto members_bytes = head.members() * voter_bytes;
        heads.require(
          page->objects.value()
            == configuration_head_bytes + members_bytes
                 + std::uint64_t{files} * reference_bytes,
          configuration_head_bytes);
        if (auto sound = heads.outcome(); !sound)
            co_return codec::failure(sound.error());

        here.origin += configuration_head_bytes;
        std::array<char, detail::configuration_members_max * voter_bytes>
          members_raw{};
        const auto member_fields = std::span<char>{members_raw}.first(
          members_bytes);
        if (
          auto read = co_await storage::detail::read_fixed(
            input, member_fields, work, here);
          !read)
            co_return codec::failure(read.error());
        std::vector<voter_key> members;
        const auto after_members = storage::detail::reserve_entries(
          members,
          static_cast<std::uint32_t>(head.members()),
          memory,
          work.policy(),
          here);
        if (!after_members) co_return codec::failure(after_members.error());
        if (
          auto ready = co_await detail::admit_fields(
            work, members_bytes, anchor);
          !ready)
            co_return codec::failure(ready.error());
        auto keys = reader(member_fields, here, snapshot_field::configuration);
        auto configuration = detail::read_members(
          keys, head, std::move(members));
        if (auto sound = keys.outcome(); !sound)
            co_return codec::failure(sound.error());

        here.origin += members_bytes;
        std::vector<snapshot_file_reference> references;
        if (
          auto room = storage::detail::reserve_entries(
            references, files, *after_members, work.policy(), here);
          !room)
            co_return codec::failure(room.error());
        for (std::uint32_t i = 0; i != files; ++i) {
            std::array<char, reference_bytes> fields{};
            if (
              auto read = co_await storage::detail::read_fixed(
                input, fields, work, here);
              !read)
                co_return codec::failure(read.error());
            auto in = reader(fields, here, snapshot_field::file_reference);
            const auto ordinal = in.number<std::uint32_t>();
            in.require(ordinal == i, 4);
            const auto pages = in.number<std::uint32_t>();
            const byte_count length{in.number<std::uint64_t>()};
            const snapshot_file_reference file{
              pages, length, in.digest<codec::immutable_object_digest>()};
            if (auto sound = in.outcome(); !sound)
                co_return codec::failure(sound.error());
            references.push_back(file);
            here.origin += reference_bytes;
        }
        const auto made = reference_of(
          expected.last_index,
          expected.last_term,
          references,
          expected.root_bytes,
          expected.root_digest);
        if (
          !made
          || references.back().pages
               != std::uint64_t{page->head.place.page} + 1U)
            co_return codec::failure(
              at(errc::malformed_data, here, snapshot_field::file_reference));
        if (*made != expected)
            co_return codec::failure(
              at(errc::wrong_context, here, snapshot_field::file_reference));
        auto padding = c;
        padding.field = static_cast<std::uint16_t>(snapshot_field::padding);
        if (
          auto zeros = co_await storage::detail::read_padding(
            input, page->padding, work, padding);
          !zeros)
            co_return codec::failure(zeros.error());
        const auto tables
          = original.charge(byte_count{head.members() * sizeof(voter_key)})
              .value()
            + original
                .charge(byte_count{files * sizeof(snapshot_file_reference)})
                .value();
        const auto remaining = codec::detail::consume_decode_budget(
          work.policy(), original, {}, byte_count{tables}, c, c.origin);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-SNAPSHOT-RETAINED"},
          remaining.has_value(),
          "a root exceeds its admitted metadata");
        co_return decoded_snapshot_root{
          {std::move(*configuration), std::move(references)},
          page->snapshot.chain,
          *remaining};
    }
};
} // namespace

seastar::future<codec::result<bytes::fragmented_buffer>> encode_snapshot_page(
  snapshot_identity snapshot,
  snapshot_page_head head,
  bytes::fragmented_buffer objects,
  codec::cooperative_work& work,
  byte_count remaining,
  bytes::allocation_charge_fn charge) {
    const auto c = snapshot_context();
    const auto size = objects.size();
    if (
      !holds(snapshot) || size > snapshot_page_entries_max
      || !holds(head, size.value()))
        co_return codec::failure(at(errc::invalid_argument, c));
    const auto layout = page_layout(size.value(), work.policy());
    if (!layout)
        co_return codec::failure(
          codec::detail::allocation_cost_error(layout.error(), c, c.origin));
    std::array<char, head_bytes> fixed{};
    wire_writer fields{fixed};
    put_head(fields, snapshot, head, layout->padding_bytes());
    co_return co_await storage::detail::encode_padded(
      fixed, std::move(objects), *layout, family, work, remaining, charge, c);
}

seastar::future<codec::result<decoded_snapshot_page>> decode_snapshot_page(
  bytes::fragmented_buffer_parser& input,
  snapshot_identity snapshot,
  snapshot_place place,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context = snapshot_context(context);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<codec::result<decoded_snapshot_page>>(
          codec::failure(error));
    };
    if (!start) return fail(start.error());
    if (!holds(snapshot) || !holds(place))
        return fail(at(errc::invalid_argument, context));
    return codec::decode_envelope<decoded_snapshot_page>(
      input,
      family,
      storage::detail::page_limits,
      memory,
      work,
      page_reader{snapshot, place, *start, memory},
      context,
      boundary);
}

codec::result<byte_count> snapshot_root_bytes(
  const group_configuration& configuration, std::uint32_t files) noexcept {
    const auto c = snapshot_context();
    if (files == 0 || files > snapshot_files_max)
        return codec::failure(at(errc::invalid_argument, c));
    const auto layout = page_layout(
      configuration_head_bytes + configuration.members().size() * voter_bytes
        + std::uint64_t{files} * reference_bytes,
      codec::limits::defaults());
    if (!layout)
        return codec::failure(
          codec::detail::allocation_cost_error(layout.error(), c, c.origin));
    return layout->encoded_bytes();
}
byte_count snapshot_root_bytes_max(std::uint64_t files) noexcept {
    constexpr auto unit = snapshot_page_unit.value();
    const auto whole = snapshot_page_overhead.value() + configuration_head_bytes
                       + detail::configuration_members_max * voter_bytes
                       + files * reference_bytes;
    return byte_count{(whole + unit - 1) / unit * unit};
}

seastar::future<codec::result<encoded_snapshot_root>> encode_snapshot_root(
  snapshot_identity snapshot,
  const snapshot_root& root,
  codec::cooperative_work& work,
  byte_count remaining,
  bytes::allocation_charge_fn charge) {
    const auto c = snapshot_context();
    const auto anchor = at(errc::success, c);
    const auto files = static_cast<std::uint32_t>(
      std::min<std::size_t>(root.files.size(), snapshot_files_max + 1U));
    const auto size = snapshot_root_bytes(root.configuration, files);
    if (!size) co_return codec::failure(size.error());
    auto reference = reference_of(
      snapshot.last_index,
      snapshot.last_term,
      root.files,
      *size,
      codec::immutable_object_digest{codec::content_digest{}});
    if (!holds(snapshot) || !reference)
        co_return codec::failure(at(errc::invalid_argument, c));
    const auto members = root.configuration.members();
    const byte_count tail_bytes{
      members.size() * voter_bytes + std::uint64_t{files} * reference_bytes};
    const auto layout = page_layout(
      configuration_head_bytes + tail_bytes.value(), work.policy());
    if (!layout)
        co_return codec::failure(
          codec::detail::allocation_cost_error(layout.error(), c, c.origin));

    std::array<char, head_bytes + configuration_head_bytes> fixed{};
    wire_writer fields{fixed};
    put_head(
      fields,
      snapshot,
      {.objects = snapshot_class::root,
       .place = {files - 1U, root.files.back().pages - 1U},
       .count = files,
       .width = reference_bytes,
       .first = 0},
      layout->padding_bytes());
    detail::put_configuration_head(fields, &root.configuration);

    auto tail = storage::detail::admit_page_tail(
      tail_bytes, work.policy(), remaining, charge, c);
    if (!tail) co_return codec::failure(tail.error());
    for (std::size_t i = 0; i != members.size() + files; ++i) {
        if (
          auto ready = co_await work.admit(
            byte_count{256}, item_count{8}, anchor);
          !ready)
            co_return codec::failure(ready.error());
        if (auto ready = work.poll(anchor); !ready)
            co_return codec::failure(ready.error());
        std::array<char, reference_bytes> raw{};
        wire_writer out{raw};
        if (i < members.size()) {
            detail::put_voter(out, members[i]);
        } else {
            const auto ordinal = i - members.size();
            const auto& file = root.files[ordinal];
            out.number(static_cast<std::uint32_t>(ordinal))
              .number(file.pages)
              .number(file.bytes.value())
              .digest(file.digest);
        }
        tail->append(std::span<const char>{raw}.first(out.size())).value();
    }
    auto page = co_await storage::detail::encode_padded(
      fixed,
      tail->finish().value(),
      *layout,
      family,
      work,
      remaining,
      charge,
      c);
    if (!page) co_return codec::failure(page.error());
    const auto digest = co_await storage::detail::hash_exact(*page, work, c);
    if (!digest) co_return codec::failure(digest.error());
    reference->root_digest = *digest;
    co_return encoded_snapshot_root{std::move(*page), *reference};
}

seastar::future<codec::result<decoded_snapshot_root>> decode_snapshot_root(
  bytes::fragmented_buffer_parser& input,
  group_id group,
  const snapshot_reference& reference,
  std::optional<entry_chain> chain,
  codec::decode_budget memory,
  codec::cooperative_work& work,
  codec::field_context context,
  codec::input_boundary boundary) {
    context = snapshot_context(context);
    const auto start = codec::detail::integer_read_start(
      input, context, boundary);
    const auto fail = [](codec::error error) {
        return seastar::make_ready_future<codec::result<decoded_snapshot_root>>(
          codec::failure(error));
    };
    if (!start) return fail(start.error());
    if (
      !is_valid(group) || (chain && *chain == empty_chain)
      || !validate_snapshot_reference(reference))
        return fail(at(errc::invalid_argument, context));
    return storage::detail::decode_pinned<decoded_snapshot_root>(
      input,
      family,
      reference.root_digest,
      memory,
      work,
      root_reader{group, chain, reference, *start, memory},
      context,
      boundary,
      reference.root_bytes);
}

} // namespace kwaque::raft
