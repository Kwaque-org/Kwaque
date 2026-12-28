#include "src/raft/tests/metadata_journal_fuzz_cases.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/bytes/fragmented_buffer_builder.h"
#include "src/bytes/fragmented_buffer_parser.h"
#include "src/codec/cooperative.h"
#include "src/codec/envelope.h"
#include "src/codec/limits.h"
#include "src/codec/xxh3.h"
#include "src/raft/journal_format.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/tests/journal_fixture.h"
#include "src/runtime/file_position.h"
#include "src/runtime/testing/fuzz_verdict.h"
#include "src/storage/tests/segment_test_support.h"

#include <seastar/core/abort_source.hh>

#include <algorithm>
#include <array>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace kwaque::raft::testing {
namespace {
enum class shape : std::uint8_t { record, request, page, root };
struct listed final {
    std::string_view name;
    shape as;
    journal_incarnation_id file{};
    std::uint64_t position{0};
    snapshot_place place{};
};
const std::vector<listed>& table() {
    static const auto made = [] {
        std::vector<listed> all;
        for (const auto& of : placed_records())
            all.push_back(
              {.name = of.name,
               .as = shape::record,
               .file = of.file,
               .position = of.position});
        for (const auto& of : placed_entry_records())
            all.push_back(
              {.name = of.name,
               .as = shape::record,
               .file = first_file(),
               .position = of.position});
        for (const auto& of : placed_pages())
            all.push_back(
              {.name = of.name, .as = shape::page, .place = of.head.place});
        all.push_back({.name = "snapshot_root", .as = shape::root});
        all.push_back({.name = "operator_request", .as = shape::request});
        return all;
    }();
    return made;
}
const std::string& checked_in(std::size_t at) {
    static std::vector<std::optional<std::string>> read(table().size());
    if (!read[at]) read[at] = fixture(table()[at].name);
    return *read[at];
}

// What a decode made of some bytes: its refusal, or how far it read and what
// the value it decoded encodes to.
struct seen final {
    std::optional<errc> error;
    std::uint64_t consumed{0};
    std::optional<errc> refused;
    std::string canonical;
    bool operator==(const seen&) const = default;
};
template<typename T>
void keep(seen& into, const codec::result<T>& encoded, std::string bytes) {
    if (encoded)
        into.canonical = std::move(bytes);
    else
        into.refused = encoded.error().code();
}
void encode_again(
  seen& into,
  const listed& of,
  decoded_journal_record decoded,
  codec::cooperative_work& work) {
    auto file = file_context(decoded.file);
    file.ring_size = model::ring_size_max;
    const runtime::file_position position{of.position};
    bytes::fragmented_buffer_builder out;
    if (auto* entries = std::get_if<journal_entries>(&decoded.value)) {
        std::vector<bytes::fragmented_buffer> data;
        std::vector<journal_entry_view> views;
        data.reserve(entries->entries().size());
        for (const auto& entry : entries->entries()) {
            data.push_back(entries->data(entry).value());
            views.push_back({entry.head.term, entry.head.kind, &data.back()});
        }
        // The bytes do not say what stood before them, only that something did.
        const auto first = entries->first_index();
        const auto done = append_journal_entries(
                            out,
                            entries->group(),
                            first,
                            first.value() == 1 ? empty_chain : chain_at_two(),
                            views,
                            file,
                            position,
                            decoded.stamps,
                            work)
                            .get();
        keep(into, done, flat(out.finish().value()));
        return;
    }
    const auto done = std::visit(
      [&]<typename T>(const T& value) -> codec::result<void> {
          if constexpr (std::constructible_from<journal_fixed_record, T>)
              return append_journal_record(
                out,
                value,
                file,
                position,
                decoded.stamps,
                codec::limits::defaults());
          else
              return {};
      },
      decoded.value);
    keep(into, done, flat(out.finish().value()));
}

seen observe(
  const listed& of,
  const snapshot_reference& reference,
  const std::string& wire,
  std::size_t width) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    // A fixture buffer holds a thousand fragments and a few more.
    width = std::max(width, (wire.size() + 999U) / 1000U);
    bytes::fragmented_buffer_parser input{buffer(wire, width)};
    const auto memory = reserve(input, work);
    constexpr auto complete = codec::input_boundary::complete;
    const byte_count room{4_MiB};
    seen result;
    const auto decode = [&](auto future, auto encode) {
        auto decoded = std::move(future).get();
        result.consumed = input.bytes_consumed().value();
        if (decoded)
            encode(std::move(*decoded));
        else
            result.error = decoded.error().code();
    };
    switch (of.as) {
    case shape::record:
        decode(
          decode_journal_record(
            input,
            {.owner = owner(),
             .file = of.file,
             .alignment = alignment(4096),
             .position = runtime::file_position{of.position},
             .group = std::nullopt},
            memory,
            work,
            {},
            complete),
          [&](decoded_journal_record value) {
              encode_again(result, of, std::move(value), work);
          });
        break;
    case shape::request:
        decode(
          decode_operator_request(
            input, whole_store(), memory, work, {}, complete),
          [&](const decoded_operator_request& value) {
              const auto done = encode_operator_request(
                value.value, whole_store(), codec::limits::defaults());
              keep(result, done, done ? flat(*done) : std::string{});
          });
        break;
    case shape::page:
        decode(
          decode_snapshot_page(
            input, snapshot_of_fixture(), of.place, memory, work, {}, complete),
          [&](decoded_snapshot_page value) {
              const auto done = encode_snapshot_page(
                                  snapshot_of_fixture(),
                                  value.head,
                                  std::move(value.objects),
                                  work,
                                  room,
                                  charge)
                                  .get();
              keep(result, done, done ? flat(*done) : std::string{});
          });
        break;
    case shape::root:
        decode(
          decode_snapshot_root(
            input,
            vnode_zero,
            reference,
            chain_at_six(),
            memory,
            work,
            {},
            complete),
          [&](const decoded_snapshot_root& value) {
              const auto done
                = encode_snapshot_root(
                    snapshot_of_fixture(), value.value, work, room, charge)
                    .get();
              keep(result, done, done ? flat(done->bytes) : std::string{});
          });
        break;
    }
    return result;
}

// The frame holds a header that says where its body begins.
bool sealable(const std::string& wire) {
    if (wire.size() < codec::envelope_prefix_bytes) return false;
    const auto header = storage::testing::get(wire, 10, 2);
    return header >= codec::envelope_prefix_bytes && header <= wire.size();
}
// What a marker would name these bytes by, were they a root's.
snapshot_reference naming(const std::string& wire) {
    auto reference = snapshot_at_six();
    reference.root_digest = codec::immutable_object_digest{
      codec::xxh3_128(wire.data(), wire.size())};
    return reference;
}
} // namespace

std::span<const std::string_view> journal_case_fixtures() {
    static const auto names = [] {
        std::vector<std::string_view> all;
        for (const auto& of : table())
            all.push_back(of.name);
        return all;
    }();
    return names;
}

std::string_view check_journal_case(
  journal_case_control control, std::span<const std::uint8_t> script) {
    const auto at = control.fixture % table().size();
    const auto& of = table()[at];
    const auto& original = checked_in(at);
    const auto mutation = static_cast<journal_mutation>(
      control.mutation % journal_mutation_count);
    const auto index = std::size_t{control.low}
                       | (std::size_t{control.high} << 8U);
    const auto bit = static_cast<char>(1U << (control.bit % 8U));
    std::string wire = original;
    bool sealed = false;
    switch (mutation) {
    case journal_mutation::none:
        break;
    case journal_mutation::truncated:
        wire.resize(index % wire.size());
        break;
    case journal_mutation::flipped:
        wire[index % wire.size()] ^= bit;
        break;
    case journal_mutation::flipped_sealed:
        wire[index % wire.size()] ^= bit;
        sealed = true;
        break;
    case journal_mutation::edited:
        for (std::size_t i = 0; i + 3 <= script.size() && i != 192; i += 3)
            wire
              [(std::size_t{script[i]} | (std::size_t{script[i + 1]} << 8U))
               % wire.size()] = static_cast<char>(script[i + 2]);
        sealed = true;
        break;
    case journal_mutation::raw:
        wire.assign(script.begin(), script.end());
        sealed = (control.flags & 1U) != 0;
        break;
    }
    if (sealed && sealable(wire)) repair(wire);
    const auto reference = sealed || mutation == journal_mutation::raw
                             ? naming(wire)
                             : snapshot_at_six();

    constexpr std::array<std::size_t, 4> widths{1, 7, 67, 4096};
    const auto width = widths[control.layout % widths.size()];
    // A tail is looked at with no sum to vouch for it.
    static_cast<void>(claim_of(buffer(wire, 4096), alignment(4096)));
    const auto observed = observe(of, reference, wire, width);
    const auto other = width == widths.back()
                         ? observed
                         : observe(of, reference, wire, widths.back());
    // What a decode says does not follow how its input is cut up, but for
    // where it runs out of room.
    if (observed != other) {
        const auto spent = [](const seen& one) {
            return one.error == errc::resource_exhausted
                   || one.refused == errc::resource_exhausted;
        };
        return spent(observed) || spent(other) ? std::string_view{} : "layout";
    }
    if (observed.error) {
        if (observed.consumed != 0) return "cursor";
        return mutation == journal_mutation::none ? "listed"
                                                  : std::string_view{};
    }
    // Whatever the decoder reads the encoder writes.
    if (observed.refused) return "asymmetric";
    const auto again = observe(
      of, naming(observed.canonical), observed.canonical, 4096);
    if (again.error || again.canonical != observed.canonical) return "fixpoint";
    switch (mutation) {
    case journal_mutation::none:
        if (observed.consumed != wire.size()) return "consumed";
        if (observed.canonical != original) return "canonical";
        break;
    case journal_mutation::truncated:
        return "truncated";
    case journal_mutation::flipped:
        return "flipped";
    case journal_mutation::flipped_sealed:
    case journal_mutation::edited:
    case journal_mutation::raw:
        // Every byte that was read is in the value: written again they are the
        // same, but for the version of the writer, and for the chain of
        // entries, which the bytes alone do not vouch for.
        auto same = observed.canonical;
        if (same.size() != observed.consumed) return "size";
        same.replace(6, 2, wire, 6, 2);
        if (of.as == shape::record && same[32] == 3)
            same.replace(80, 16, wire, 80, 16);
        repair(same);
        if (same != wire.substr(0, same.size())) return "ignored";
        break;
    }
    return {};
}

void exercise_journal_case(std::span<const std::uint8_t> script) {
    if (script.size() > metadata_journal_fuzz_max_input) return;
    std::array<std::uint8_t, journal_case_control_bytes> head{};
    const auto prefix = std::min(script.size(), head.size());
    std::copy_n(script.begin(), prefix, head.begin());
    const auto broke = check_journal_case(
      {head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7]},
      script.subspan(prefix));
    if (!broke.empty())
        runtime::testing::fail_fuzz_verdict(
          broke, table()[head[0] % table().size()].name);
}
} // namespace kwaque::raft::testing
