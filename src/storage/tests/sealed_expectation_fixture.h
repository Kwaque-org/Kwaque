#pragma once

#include "src/base/units.h"
#include "src/codec/digest.h"
#include "src/codec/format_registry.h"
#include "src/model/epoch.h"
#include "src/model/identity.h"
#include "src/model/position.h"
#include "src/runtime/file_position.h"
#include "src/runtime/time.h"
#include "src/storage/footer_format.h"
#include "src/storage/format_context.h"
#include "src/storage/local_metadata.h"
#include "src/storage/local_types.h"
#include "src/storage/page_ref.h"
#include "src/storage/sealed_expectation.h"
#include "src/storage/sparse_index_format.h"

#include <array>
#include <cstdint>

// One sealed segment's expectation, as a seal publishes it: what the
// expectation's tests and its memory probe measure alike.
namespace kwaque::storage::testing::sealed_fixture {

template<typename Id>
Id id(std::uint8_t byte) {
    std::array<std::uint8_t, 16> bytes;
    bytes.fill(byte);
    return Id::make(bytes).value();
}
inline codec::content_digest digest(unsigned char byte) {
    codec::content_digest value;
    value.fill(byte);
    return value;
}
inline storage_alignment alignment() {
    return storage_alignment::make(byte_count{4096}).value();
}
inline segment_context segment() {
    return segment_context::make(
             id<model::cluster_id>(1),
             id<model::topic_id>(2),
             id<model::range_id>(3),
             id<model::segment_id>(4),
             model::segment_generation::make(5).value())
      .value();
}
inline local_segment_descriptor descriptor() {
    return {
      segment(),
      model::segment_relative_end{0},
      alignment(),
      storage_profile::v1,
      1,
      local_layout_kind::initial,
      8,
      byte_count{1U << 20U},
      runtime::monotonic_duration{3'600'000'000'000}};
}
// Two blocks of records 100 and 101 from the data start at 4096, their
// footer ending at 8192, where the sealed root's 4096 bytes follow.
inline coverage covered() {
    return coverage{
      model::range_logical_span::make(
        model::range_logical_end{100}, model::range_logical_end{102})
        .value(),
      model::segment_relative_span::make(
        model::segment_relative_end{0}, model::segment_relative_end{2})
        .value(),
      model::file_byte_span::make(
        runtime::file_position{4096}, runtime::file_position{8192})
        .value()};
}
inline local_root_reference retry_root() {
    return local_root_reference::make(
             local_root_kind::sealed_retry,
             local_object_sequence::make(50).value(),
             runtime::file_position{8192},
             byte_count{4096},
             page_count::make(1).value(),
             codec::immutable_object_digest{digest(0x51)})
      .value();
}
inline local_root_reference index_root() {
    return local_root_reference::make(
             local_root_kind::index,
             local_object_sequence::make(90).value(),
             runtime::file_position{0},
             byte_count{4096},
             page_count::make(1).value(),
             codec::immutable_object_digest{digest(0x52)})
      .value();
}
inline local_footer_reference boundary() {
    return local_footer_reference::make(
             runtime::file_position{8192},
             byte_count{4096},
             static_cast<std::uint16_t>(codec::format_family::sealed_extent),
             codec::immutable_object_digest{digest(0x51)})
      .value();
}
inline segment_history_context history() {
    return {
      segment(),
      alignment(),
      runtime::file_position{4096},
      model::range_logical_end{100},
      model::segment_relative_end{0},
      storage_profile::v1};
}
// What a seal publishes: its sealed-retry root, with the index root its seal
// named first when `indexed`.
inline sealed_segment_expectation sealed(bool indexed) {
    sealed_segment_expectation value{
      id<device_store_id>(9),
      local_publication_generation::make(indexed ? 3 : 2).value(),
      {segment(), local_object_state::sealed, boundary(), {}},
      descriptor(),
      {},
      history(),
      {covered(),
       codec::extent_digest{digest(0x53)},
       runtime::file_position{12288}}};
    if (indexed) {
        value.publication.roots.push_back(index_root());
        value.roots.emplace_back(
          sparse_index_context::make(
            segment(),
            covered(),
            codec::extent_digest{digest(0x53)},
            alignment())
            .value());
    }
    value.publication.roots.push_back(retry_root());
    value.roots.emplace_back(
      footer_expectation{history(), runtime::file_position{8192}});
    return value;
}

} // namespace kwaque::storage::testing::sealed_fixture
