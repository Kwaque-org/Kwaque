#include "src/metadata/state_load.h"

#include "src/base/error.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/model/range_descriptor.h"
#include "src/model/topic_state.h"
#include "src/model/vnode.h"
#include "src/raft/snapshot_format.h"

#include <seastar/core/byteorder.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/coroutine/maybe_yield.hh>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::metadata {
namespace {
using raft::snapshot_class;
constexpr std::size_t length_bytes = 8;
} // namespace

std::string_view to_string(snapshot_defect why) noexcept {
    switch (why) {
    case snapshot_defect::unknown_class:
        return "holds objects that this build does not know";
    case snapshot_defect::malformed:
        return "holds an object that is not of its kind's bytes";
    case snapshot_defect::out_of_order:
        return "holds its objects out of their order";
    case snapshot_defect::foreign_group:
        return "holds an object of another group";
    case snapshot_defect::unrelated:
        return "holds objects that do not agree with each other";
    }
    return "no broker writes";
}

state_load::~state_load() {
    if (kept_) return;
    account_.settle(charged_, 0);
    account_.settle_producers(producers_, 0);
}

// A range that takes a topic's keys, if it lies in this group, is there.
bool state_load::has_its_range(const model::range_place& of) const noexcept {
    if (of.retired || !into_.is_place_of(model::key_hash(of.range)))
        return true;
    const auto* found = into_.ranges.find(of.range);
    return found && found->topic == of.topic && found->interval == of.interval
           && found->generation == of.generation
           && found->parents == of.parents;
}

std::optional<snapshot_defect> state_load::put(topic&& of) {
    if (last_topic_ && !canonical_order{}(*last_topic_, of.id))
        return snapshot_defect::out_of_order;
    if (
      !into_.is_place_of(model::key_hash(of.id))
      || !into_.is_place_of(model::key_hash(of.key())))
        return snapshot_defect::foreign_group;
    if (of.changed_at > into_.self->last_proposed_at)
        return snapshot_defect::unrelated;
    const auto id = of.id;
    into_.topics.insert(id, std::move(of), at_);
    last_topic_ = id;
    const auto& there = *into_.topics.find(id);
    if (
      there.state != model::topic_state::deleting && !into_.names.claim(there))
        return snapshot_defect::unrelated;
    return std::nullopt;
}
std::optional<snapshot_defect> state_load::put(topic_range&& of) {
    const auto key = of.key();
    if (last_row_ && !canonical_order{}(*last_row_, key))
        return snapshot_defect::out_of_order;
    // A topic is loaded before its ranges.
    if (!into_.topics.find(key.topic)) return snapshot_defect::unrelated;
    if (std::max(of.created_at, of.retired_at) > into_.self->last_proposed_at)
        return snapshot_defect::unrelated;
    into_.topic_ranges.insert(key, std::move(of), at_);
    last_row_ = key;
    return std::nullopt;
}
std::optional<snapshot_defect> state_load::put(range&& of) {
    if (last_range_ && !canonical_order{}(*last_range_, of.id))
        return snapshot_defect::out_of_order;
    if (!into_.is_place_of(model::key_hash(of.id)))
        return snapshot_defect::foreign_group;
    auto newest = std::max(of.created_at, of.sealed_at);
    auto last = of.active ? of.active->opened : model::log_index{};
    for (const auto& record : of.records) {
        newest = std::max(newest, record.until);
        last = std::max(last, record.last);
    }
    if (newest > into_.self->last_proposed_at || last > at_)
        return snapshot_defect::unrelated;
    const auto id = of.id;
    into_.ranges.insert(id, std::move(of), at_);
    last_range_ = id;
    return std::nullopt;
}

std::optional<snapshot_defect> state_load::put(const producer& of) {
    if (last_producer_ && !canonical_order{}(*last_producer_, of.id))
        return snapshot_defect::out_of_order;
    if (!into_.is_place_of(model::key_hash(of.id)))
        return snapshot_defect::foreign_group;
    if (of.active_at > into_.self->last_proposed_at)
        return snapshot_defect::unrelated;
    into_.producers.insert(of.id, of, at_);
    last_producer_ = of.id;
    return std::nullopt;
}

// What a page has of the closed segments that the ranges before it count.
std::optional<snapshot_defect>
state_load::take_segments(std::uint32_t runs, std::span<const char> page) {
    constexpr auto head = manifest_run_bytes.value();
    constexpr auto width = closed_segment_bytes.value();
    for (std::uint32_t i = 0; i != runs; ++i) {
        if (page.size() < head) return snapshot_defect::malformed;
        const auto run = read_manifest_run(page.first<head>());
        page = page.subspan(head);
        if (!run || run->count > page.size() / width)
            return snapshot_defect::malformed;
        // Those of a range go on only where a page began.
        const bool goes_on = i == 0 && last_listed_ == run->range;
        if (
          !goes_on && last_listed_
          && !canonical_order{}(*last_listed_, run->range))
            return snapshot_defect::out_of_order;
        const auto* found = into_.ranges.find(run->range);
        if (
          !found
          || run->count > found->closed_segments - found->segments.size())
            return snapshot_defect::unrelated;
        if (run->first != found->segments.size())
            return snapshot_defect::out_of_order;
        bool sound = true;
        into_.ranges.change(run->range, at_, [&](range& of) {
            for (std::uint32_t row = 0; row != run->count && sound; ++row) {
                const auto read = read_closed_segment(page.first<width>());
                page = page.subspan(width);
                sound = read.has_value();
                if (sound) of.segments.close(*read);
            }
        });
        if (!sound) return snapshot_defect::malformed;
        last_listed_ = run->range;
    }
    if (!page.empty()) return snapshot_defect::malformed;
    return std::nullopt;
}

// Objects that each state their length.
template<typename Read, typename Put>
std::optional<snapshot_defect> state_load::take_stated(
  std::uint32_t count,
  std::span<const char> page,
  const Read& read,
  const Put& put) {
    for (std::uint32_t i = 0; i != count; ++i) {
        if (page.size() < length_bytes) return snapshot_defect::malformed;
        const auto size = seastar::read_le<std::uint32_t>(page.data());
        const auto zero = seastar::read_le<std::uint32_t>(
          page.data() + sizeof(size));
        page = page.subspan(length_bytes);
        if (zero != 0 || size > page.size()) return snapshot_defect::malformed;
        auto object = read(page.first(size));
        if (!object) return snapshot_defect::malformed;
        if (const auto why = put(std::move(*object))) return why;
        page = page.subspan(size);
    }
    if (!page.empty()) return snapshot_defect::malformed;
    return std::nullopt;
}

// Objects that are all of one width.
template<std::size_t Width, typename Read>
std::optional<snapshot_defect> state_load::take_equal(
  const raft::snapshot_page_head& head,
  std::span<const char> page,
  const Read& read) {
    if (head.width != Width) return snapshot_defect::malformed;
    for (; !page.empty(); page = page.subspan(Width)) {
        auto object = read(page.template first<Width>());
        if (!object) return snapshot_defect::malformed;
        if (const auto why = put(std::move(*object))) return why;
    }
    return std::nullopt;
}

std::optional<snapshot_defect> state_load::take_objects(
  const raft::snapshot_page_head& head, std::span<const char> page) {
    switch (head.objects) {
    case snapshot_class::topics:
        if (head.width != 0) return snapshot_defect::malformed;
        return take_stated(head.count, page, read_topic, [this](topic&& of) {
            return put(std::move(of));
        });
    case snapshot_class::topic_ranges:
        return take_equal<topic_range_bytes.value()>(
          head, page, read_topic_range);
    case snapshot_class::ranges:
        if (head.width != 0) return snapshot_defect::malformed;
        return take_stated(head.count, page, read_range, [this](range&& of) {
            return put(std::move(of));
        });
    case snapshot_class::manifest:
        if (head.width != 0) return snapshot_defect::malformed;
        return take_segments(head.count, page);
    case snapshot_class::producers:
        return take_equal<producer_bytes.value()>(head, page, read_producer);
    default:
        return snapshot_defect::unknown_class;
    }
}

std::optional<snapshot_defect> state_load::take(
  const raft::snapshot_page_head& head,
  const bytes::fragmented_buffer& objects) {
    if (head.objects == snapshot_class::group_state) {
        // One state has one encoding: its width is stated.
        if (into_.self) return snapshot_defect::out_of_order;
        if (head.width != group_state_bytes.value())
            return snapshot_defect::malformed;
        const auto state = decode_group_state(into_.group, objects);
        if (!state) return snapshot_defect::malformed;
        into_.self = *state;
        return std::nullopt;
    }
    if (!into_.self || head.objects < class_)
        return snapshot_defect::out_of_order;
    if (head.objects != class_) {
        class_ = head.objects;
        taken_ = 0;
    }
    if (head.first != taken_) return snapshot_defect::out_of_order;
    taken_ += head.count;
    if (!page_)
        page_ = std::make_unique_for_overwrite<char[]>(
          raft::snapshot_page_entries_max.value());
    const std::span<char> page{page_.get(), objects.size().value()};
    objects.copy_prefix_to(page);
    const auto why = take_objects(head, page);
    const auto held = into_.held();
    account_.settle(std::exchange(charged_, held), held);
    const auto producers = into_.producers.size();
    account_.settle_producers(std::exchange(producers_, producers), producers);
    return why;
}

bool state_load::is_whole(const range& of) const noexcept {
    // What removes a topic's rows leaves none of a range that is there.
    const bool listed = !into_.is_place_of(model::key_hash(of.topic))
                        || into_.topic_ranges.find({of.topic, of.id});
    return listed && is_valid(of)
           && (of.segments.empty() || of.segments.back().ended_at <= into_.self->last_proposed_at);
}

seastar::future<std::optional<snapshot_defect>> state_load::finish() {
    if (!into_.self) co_return snapshot_defect::malformed;
    std::optional<model::topic_id> last;
    std::vector<const topic_range*> rows;
    for (;;) {
        const topic* next = nullptr;
        into_.topics.each(last, [&](const model::topic_id&, const topic& of) {
            next = &of;
            return false;
        });
        if (!next) break;
        last = next->id;
        // The rows of one that is being deleted go in pieces.
        if (next->state != model::topic_state::deleting) {
            rows.clear();
            into_.topic_ranges.each(
              topic_range_key{next->id, {}},
              [&](const topic_range_key& key, const topic_range& row) {
                  if (key.topic != next->id) return false;
                  rows.push_back(&row);
                  return true;
              });
            if (
              !is_one_history(rows)
              || !std::ranges::all_of(rows, [this](const topic_range* row) {
                     return has_its_range(row->place);
                 }))
                co_return snapshot_defect::unrelated;
        }
        co_await seastar::coroutine::maybe_yield();
    }
    std::optional<model::range_id> last_range;
    for (;;) {
        const range* next = nullptr;
        into_.ranges.each(
          last_range, [&](const model::range_id&, const range& of) {
              next = &of;
              return false;
          });
        if (!next) co_return std::nullopt;
        if (!is_whole(*next)) co_return snapshot_defect::unrelated;
        into_.ahead += into_.ahead_of(next->id);
        last_range = next->id;
        co_await seastar::coroutine::maybe_yield();
    }
}

} // namespace kwaque::metadata
