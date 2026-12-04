#include "src/storage/sealed_expectation.h"

#include "src/codec/digest.h"
#include "src/codec/format_registry.h"
#include "src/storage/format_context.h"
#include "src/storage/format_internal.h"
#include "src/storage/page_internal.h"
#include "src/storage/sparse_index_format.h"

#include <algorithm>
#include <optional>
#include <utility>
#include <variant>

namespace kwaque::storage {
namespace {
using detail::load;
using detail::page_error;
using detail::store;

constexpr auto sealed_family = static_cast<std::uint16_t>(
  codec::format_family::sealed_extent);

codec::field_context at(codec::field_context c, std::uint64_t offset) noexcept {
    return {c.origin + offset, c.family, c.field};
}

// The history a sealed extent is held to: the descriptor's, with the data
// start, from where the extent's records begin.
segment_history_context derived_history(
  const local_segment_descriptor& descriptor,
  const storage::coverage& covered,
  runtime::file_position data_start) noexcept {
    return {
      descriptor.segment,
      descriptor.alignment,
      data_start,
      covered.logical().begin(),
      descriptor.physical_origin,
      descriptor.profile};
}

// The context a root of a sealed publication is opened with: an index's is
// the descriptor's scope over the extent, a sealed-retry root's the history
// at the sealed root. No other kind is in a sealed publication.
std::optional<local_bundle_context> derived_context(
  const local_root_reference& root,
  const local_segment_descriptor& descriptor,
  const segment_history_context& history,
  const segment_immutable_expectation& extent,
  const local_footer_reference& boundary) noexcept {
    switch (root.kind()) {
    case local_root_kind::index: {
        const auto scope = sparse_index_context::make(
          descriptor.segment,
          extent.coverage,
          extent.digest,
          descriptor.alignment,
          descriptor.profile);
        if (!scope) return std::nullopt;
        return local_bundle_context{*scope};
    }
    case local_root_kind::sealed_retry:
        return local_bundle_context{
          footer_expectation{history, boundary.position()}};
    case local_root_kind::checkpoint:
    case local_root_kind::manifest:
        break;
    }
    return std::nullopt;
}

bool same_context(
  const local_bundle_context& given,
  const local_bundle_context& derived) noexcept {
    if (const auto* scope = std::get_if<sparse_index_context>(&derived)) {
        const auto* other = std::get_if<sparse_index_context>(&given);
        return other && *other == *scope;
    }
    if (const auto* location = std::get_if<footer_expectation>(&derived)) {
        const auto* other = std::get_if<footer_expectation>(&given);
        return other && other->history == location->history
               && other->position == location->position;
    }
    return false;
}

// Where the publication's roots break the rules a sealed one keeps, as its
// own reader holds them: index, then sealed retry, each at most once and
// aligned to the segment, and a sealed-retry root that is the sealed root
// the boundary names, the file ending where it ends. Nothing when they hold.
enum class root_fault : std::uint8_t { none, root, boundary, file_end };
struct root_check final {
    root_fault fault{root_fault::none};
    std::size_t at{0};
};
root_check check_roots(
  const local_object_publication& publication,
  storage_alignment alignment,
  runtime::file_position file_end) noexcept {
    std::uint16_t previous = 0;
    bool sealed_retry = false;
    for (std::size_t i = 0; i != publication.roots.size(); ++i) {
        const auto& root = publication.roots[i];
        const auto code = static_cast<std::uint16_t>(root.kind());
        if (
          (root.kind() != local_root_kind::index
           && root.kind() != local_root_kind::sealed_retry)
          || code <= previous || !root.validate_alignment(alignment))
            return {root_fault::root, i};
        previous = code;
        if (root.kind() != local_root_kind::sealed_retry) continue;
        sealed_retry = true;
        const auto& boundary = *publication.boundary;
        if (
          boundary.family() != sealed_family
          || boundary.position() != root.position()
          || boundary.bytes() != root.bytes()
          || boundary.digest() != root.digest())
            return {root_fault::boundary, i};
        const auto end = root.position().checked_add(root.bytes());
        if (!end || *end != file_end) return {root_fault::file_end, i};
    }
    if (!sealed_retry) return {root_fault::root, publication.roots.size()};
    return {};
}

// Where the history and the extent break what their readers hold them to:
// the data start as a footer's location is held, nonzero, aligned and at or
// before the sealed root; the extent as the extent verifier admits one,
// inside the history, aligned, no more records than offsets and bytes for
// any record, and before the sealed root that follows it; and the file no
// longer than the descriptor allows. Nothing when they hold.
enum class extent_fault : std::uint8_t { none, history, extent, file_end };
extent_fault check_extent(
  const local_segment_descriptor& descriptor,
  const segment_history_context& history,
  const segment_immutable_expectation& extent,
  const local_footer_reference& boundary) noexcept {
    const auto start = history.data_start;
    if (
      start.value() == 0 || !history.alignment.aligned(start)
      || boundary.position() < start)
        return extent_fault::history;
    const auto& covered = extent.coverage;
    if (
      covered.physical().begin() < history.physical_origin
      || covered.bytes().begin() < start
      || !history.alignment.aligned(covered.bytes().begin())
      || covered.physical().count().value() > covered.logical().count().value()
      || (!covered.physical().empty() && covered.bytes().empty())
      || covered.bytes().end() > boundary.position())
        return extent_fault::extent;
    if (extent.file_end.value() > descriptor.maximum_data_bytes.value())
        return extent_fault::file_end;
    return extent_fault::none;
}

template<std::size_t N, std::size_t M>
void copy_into(
  std::array<char, N>& out, std::size_t offset, const std::array<char, M>& in) {
    static_assert(M <= N);
    std::ranges::copy(in, std::span{out}.subspan(offset, M).begin());
}
template<std::size_t M>
std::array<char, M> copy_from(std::span<const char> in, std::size_t offset) {
    std::array<char, M> out{};
    std::ranges::copy(in.subspan(offset, M), out.begin());
    return out;
}
} // namespace

codec::result<encoded_sealed_expectation> encode_sealed_expectation(
  const sealed_segment_expectation& expected, codec::field_context c) noexcept {
    const auto refused = [c] {
        return codec::failure(page_error(errc::invalid_argument, c));
    };
    const auto& publication = expected.publication;
    const auto& descriptor = expected.descriptor;
    const auto count = publication.roots.size();
    if (
      expected.device.is_nil() || !expected.generation.is_valid()
      || publication.segment != descriptor.segment
      || publication.state != local_object_state::sealed
      || !publication.boundary || count == 0
      || count > sealed_expectation_maximum_roots
      || expected.roots.size() != count)
        return refused();
    if (!detail::validate_local_descriptor(descriptor, std::nullopt, c))
        return refused();
    if (!publication.boundary->validate_alignment(descriptor.alignment))
        return refused();
    // What decoding derives must be what is given, or it would not come
    // back as it was.
    if (
      expected.history
      != derived_history(
        descriptor, expected.extent.coverage, expected.history.data_start))
        return refused();
    if (
      check_extent(
        descriptor, expected.history, expected.extent, *publication.boundary)
      != extent_fault::none)
        return refused();
    if (
      check_roots(publication, descriptor.alignment, expected.extent.file_end)
        .fault
      != root_fault::none)
        return refused();
    for (std::size_t i = 0; i != count; ++i) {
        const auto derived = derived_context(
          publication.roots[i],
          descriptor,
          expected.history,
          expected.extent,
          *publication.boundary);
        if (!derived || !same_context(expected.roots[i], *derived))
            return refused();
    }
    encoded_sealed_expectation output;
    auto& bytes = output.bytes_;
    store<0>(bytes, sealed_expectation_version);
    store<2>(bytes, static_cast<std::uint16_t>(count));
    store<4>(bytes, sealed_expectation_boundary_is_root);
    detail::write_id<8>(bytes, expected.device);
    store<24>(bytes, expected.generation.value());
    std::array<char, detail::local_descriptor_payload_bytes> described{};
    detail::write_local_descriptor(described, descriptor);
    copy_into(bytes, 32, described);
    std::array<char, 48> boundary{};
    detail::write_local_footer_reference(boundary, *publication.boundary);
    copy_into(bytes, 152, boundary);
    detail::write_coverage<200>(bytes, expected.extent.coverage);
    detail::write_digest<248>(bytes, expected.extent.digest);
    store<280>(bytes, expected.extent.file_end.value());
    store<288>(bytes, expected.history.data_start.value());
    for (std::size_t i = 0; i != count; ++i) {
        std::array<char, sealed_expectation_root_bytes> root{};
        detail::write_local_root(root, publication.roots[i]);
        copy_into(
          bytes,
          sealed_expectation_fixed_bytes + i * sealed_expectation_root_bytes,
          root);
    }
    output.size_ = sealed_expectation_bytes(count);
    return output;
}

codec::result<sealed_segment_expectation> expect_sealed(
  device_store_id device,
  local_publication_generation generation,
  const local_object_publication& publication,
  const local_segment_descriptor& descriptor,
  model::range_logical_end origin,
  runtime::file_position data_start,
  const segment_immutable_expectation& extent) {
    if (
      publication.state != local_object_state::sealed || !publication.boundary
      || publication.segment != descriptor.segment
      || extent.coverage.logical().begin() != origin)
        return codec::failure(page_error(errc::wrong_context, {}));
    sealed_segment_expectation output{
      device,
      generation,
      publication,
      descriptor,
      {},
      derived_history(descriptor, extent.coverage, data_start),
      extent};
    output.roots.reserve(publication.roots.size());
    for (const auto& root : publication.roots) {
        auto derived = derived_context(
          root, descriptor, output.history, extent, *publication.boundary);
        if (!derived)
            return codec::failure(page_error(errc::invalid_argument, {}));
        output.roots.push_back(std::move(*derived));
    }
    return output;
}

codec::result<sealed_segment_expectation>
decode_sealed_expectation(std::span<const char> bytes, codec::field_context c) {
    const auto bad = [c](std::uint64_t offset) {
        return codec::failure(page_error(errc::malformed_data, c, offset));
    };
    if (bytes.size() < sealed_expectation_fixed_bytes) return bad(bytes.size());
    const auto fixed = copy_from<sealed_expectation_fixed_bytes>(bytes, 0);
    const auto version = load<0, std::uint16_t>(fixed);
    if (version == 0) return bad(0);
    if (version != sealed_expectation_version)
        return codec::failure(page_error(errc::unsupported_format, c));
    const auto count = load<2, std::uint16_t>(fixed);
    if (count == 0 || count > sealed_expectation_maximum_roots) return bad(2);
    const auto size = sealed_expectation_bytes(count);
    if (bytes.size() != size) return bad(std::min(bytes.size(), size));
    if (load<4, std::uint32_t>(fixed) != sealed_expectation_boundary_is_root)
        return bad(4);
    const auto device = detail::read_id<8, device_store_id>(fixed, c);
    if (!device) return codec::failure(device.error());
    const auto generation = local_publication_generation::make(
      load<24, std::uint64_t>(fixed));
    if (!generation) return bad(24);
    const auto descriptor = detail::read_local_descriptor(
      copy_from<detail::local_descriptor_payload_bytes>(bytes, 32), at(c, 32));
    if (!descriptor) return codec::failure(descriptor.error());
    if (
      auto valid = detail::validate_local_descriptor(
        *descriptor, std::nullopt, at(c, 32));
      !valid)
        return codec::failure(valid.error());
    const auto boundary = detail::read_local_footer_reference(
      copy_from<48>(bytes, 152), at(c, 152));
    if (!boundary) return codec::failure(boundary.error());
    if (boundary->family() != sealed_family) return bad(152 + 12);
    if (!boundary->validate_alignment(descriptor->alignment)) return bad(152);
    const auto covered = detail::read_coverage<200>(fixed, c);
    if (!covered) return codec::failure(covered.error());
    const auto digest = detail::read_digest<248>(fixed);
    if (!digest) return bad(248 + codec::content_digest_bytes);
    const runtime::file_position file_end{load<280, std::uint64_t>(fixed)};
    const runtime::file_position data_start{load<288, std::uint64_t>(fixed)};

    sealed_segment_expectation output{
      *device,
      *generation,
      local_object_publication{
        descriptor->segment, local_object_state::sealed, *boundary, {}},
      *descriptor,
      {},
      derived_history(*descriptor, *covered, data_start),
      segment_immutable_expectation{
        *covered, codec::extent_digest{*digest}, file_end}};
    switch (
      check_extent(*descriptor, output.history, output.extent, *boundary)) {
    case extent_fault::none:
        break;
    case extent_fault::history:
        return bad(288);
    case extent_fault::extent:
        return bad(200);
    case extent_fault::file_end:
        return bad(280);
    }
    auto& roots = output.publication.roots;
    roots.reserve(count);
    for (std::size_t i = 0; i != count; ++i) {
        const auto offset = sealed_expectation_fixed_bytes
                            + i * sealed_expectation_root_bytes;
        auto root = detail::read_local_root(
          copy_from<sealed_expectation_root_bytes>(bytes, offset),
          at(c, offset));
        if (!root) return codec::failure(root.error());
        roots.push_back(*root);
    }
    const auto checked = check_roots(
      output.publication, descriptor->alignment, file_end);
    switch (checked.fault) {
    case root_fault::none:
        break;
    case root_fault::root:
        return bad(
          sealed_expectation_fixed_bytes
          + checked.at * sealed_expectation_root_bytes);
    case root_fault::boundary:
        return bad(152);
    case root_fault::file_end:
        return bad(280);
    }
    output.roots.reserve(count);
    for (const auto& root : roots) {
        auto derived = derived_context(
          root, *descriptor, output.history, output.extent, *boundary);
        // An index of an extent that no index can name.
        if (!derived) return bad(200);
        output.roots.push_back(std::move(*derived));
    }
    return output;
}

} // namespace kwaque::storage
