#include "src/metadata/state_walk.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/wire.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/raft/journal_types.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_source.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <utility>

namespace kwaque::metadata {
namespace {
constexpr std::size_t page_bytes = raft::snapshot_page_entries_max.value();
// Before each object of a class whose objects are not of one width.
constexpr std::size_t length_bytes = 8;

bytes::fragmented_buffer copy_of(std::span<const char> page) {
    auto made = bytes::fragmented_buffer::copy_of(page);
    if (!made) throw std::bad_alloc{};
    return std::move(*made);
}
} // namespace

state_walk::state_walk(
  group_objects& of, state_account& account, model::log_index at) noexcept
  : of_(of)
  , account_(account)
  , self_(of.self)
  , listed_(of.ranges.bytes().listed) {
    of_.topics.begin_walk(at);
    of_.topic_ranges.begin_walk(at);
    of_.ranges.begin_walk(at);
    of_.producers.begin_walk(at);
}

state_walk::~state_walk() {
    const auto before = of_.held();
    of_.topics.end_walk();
    of_.topic_ranges.end_walk();
    of_.ranges.end_walk();
    of_.producers.end_walk();
    account_.settle(before, of_.held());
}

template<typename Table, typename Key>
std::optional<raft::snapshot_objects> state_walk::page_of(
  Table& table,
  raft::snapshot_class of,
  std::uint32_t width,
  place<Key>& at,
  bool more) {
    codec::wire_writer out{std::span{page_.get(), page_bytes}};
    std::optional<Key> last;
    std::uint32_t count = 0;
    table.each_walked(at.last, [&](const Key& key, const auto& object) {
        const auto size = encoded_bytes(object).value();
        const auto stated = width == 0 ? length_bytes : 0;
        if (out.size() + stated + size > page_bytes) return false;
        if (stated != 0) out.number(static_cast<std::uint32_t>(size)).zeros(4);
        const auto begins = out.size();
        write(out, object);
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-WALK-OBJECT"},
          out.size() - begins == size,
          "an object was not written in the length that it states");
        last = key;
        ++count;
        return true;
    });
    if (count == 0) {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-WALK-WHOLE"},
          at.count == table.walk_size(),
          "a walk did not give out every object that its group had");
        return std::nullopt;
    }
    raft::snapshot_objects made{
      of, count, width, at.count, copy_of({page_.get(), out.size()})};
    // Nothing below fails: a page that was refused is asked for again.
    if (!more) {
        const auto before = of_.held();
        table.pass(*last);
        account_.settle(before, of_.held());
    }
    at.last = last;
    at.count += count;
    return made;
}

std::optional<raft::snapshot_objects> state_walk::page_of_segments() {
    constexpr auto head = manifest_run_bytes.value();
    constexpr auto width = closed_segment_bytes.value();
    codec::wire_writer out{std::span{page_.get(), page_bytes}};
    std::uint32_t runs = 0;
    auto at = segments_;
    of_.ranges.each_walked(
      at.last, [&](const model::range_id& id, const range& of) {
          const auto left = of.segments.size() - at.given;
          if (left != 0) {
              const auto room = page_bytes - out.size();
              if (room < head + width) return false;
              const auto count = std::min(
                left, static_cast<std::uint32_t>((room - head) / width));
              write(out, manifest_run{id, at.given, count});
              for (std::uint32_t i = 0; i != count; ++i)
                  write(out, of.segments[at.given + i]);
              ++runs;
              at.given += count;
              if (count != left) return false;
          }
          at.listed += listed_bytes(of).value();
          at.last = id;
          at.given = 0;
          return true;
      });
    if (runs == 0) {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-WALK-SEGMENTS"},
          at.listed == listed_,
          "a walk did not give out every closed segment that its group had");
        return std::nullopt;
    }
    raft::snapshot_objects made{
      raft::snapshot_class::manifest,
      runs,
      0,
      at.runs,
      copy_of({page_.get(), out.size()})};
    at.runs += runs;
    segments_ = at;
    if (at.last) {
        const auto before = of_.held();
        of_.ranges.pass(*at.last);
        account_.settle(before, of_.held());
    }
    return made;
}

std::optional<raft::snapshot_objects> state_walk::next() {
    using raft::snapshot_class;
    if (!page_) page_ = std::make_unique_for_overwrite<char[]>(page_bytes);
    if (class_ == snapshot_class::group_state) {
        if (!self_) return std::nullopt;
        auto encoded = encode_group_state(of_.group, *self_);
        if (!encoded) {
            KWAQUE_INVARIANT(
              invariant_id{"KQ-METADATA-GROUP-STATE"},
              encoded.error().code() == errc::resource_exhausted,
              "a group's state cannot be written");
            throw std::bad_alloc{};
        }
        class_ = snapshot_class::topics;
        return raft::snapshot_objects{
          snapshot_class::group_state,
          1,
          static_cast<std::uint32_t>(group_state_bytes.value()),
          0,
          std::move(*encoded)};
    }
    if (class_ == snapshot_class::topics) {
        if (auto page = page_of(of_.topics, class_, 0, topics_)) return page;
        class_ = snapshot_class::topic_ranges;
    }
    if (class_ == snapshot_class::topic_ranges) {
        constexpr auto width = static_cast<std::uint32_t>(
          topic_range_bytes.value());
        if (auto page = page_of(of_.topic_ranges, class_, width, topic_ranges_))
            return page;
        class_ = snapshot_class::ranges;
    }
    if (class_ == snapshot_class::ranges) {
        if (auto page = page_of(of_.ranges, class_, 0, ranges_, true))
            return page;
        class_ = snapshot_class::manifest;
    }
    if (class_ == snapshot_class::manifest) {
        if (listed_ != 0)
            if (auto page = page_of_segments()) return page;
        class_ = snapshot_class::producers;
    }
    return page_of(
      of_.producers,
      class_,
      static_cast<std::uint32_t>(producer_bytes.value()),
      producers_);
}

byte_count snapshot_bytes(const group_objects& of) noexcept {
    // What a page may leave unused: less than its class's largest object, and
    // than a unit of the device's at its end.
    constexpr auto beside = raft::snapshot_page_overhead.value()
                            + raft::snapshot_page_unit.value() - 1;
    std::uint64_t total = 0, pages = 1;
    // `again` is what a page begins with that is none of its objects.
    const auto fill =
      [&](std::uint64_t bytes, std::uint64_t largest, std::uint64_t again = 0) {
          if (bytes == 0) return;
          const auto least = page_bytes - largest - again;
          const auto most = (bytes + least - 1) / least;
          pages += most;
          total += bytes + most * (beside + again);
      };
    const auto add =
      [&](const auto& table, std::uint64_t stated, std::uint64_t largest) {
          fill(table.bytes().encoded + stated * table.size(), largest);
      };
    add(of.topics, length_bytes, length_bytes + topic_bytes_max.value());
    add(of.topic_ranges, 0, topic_range_bytes.value());
    add(of.ranges, length_bytes, length_bytes + range_bytes_max.value());
    fill(
      of.ranges.bytes().listed,
      manifest_run_bytes.value() + closed_segment_bytes.value(),
      manifest_run_bytes.value());
    add(of.producers, 0, producer_bytes.value());
    // The group's own page, and the root's, which names each file.
    const auto files = pages / raft::snapshot_file_pages_max + 1;
    return byte_count{
      total + raft::snapshot_page_unit.value()
      + raft::snapshot_root_bytes_max(files).value()};
}

} // namespace kwaque::metadata
