#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/wire.h"
#include "src/codec/xxh3.h"
#include "src/metadata/objects_examine.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_load.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/metadata_group.h"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {

// A vnode's objects by themselves.
struct bare_group final {
    explicit bare_group(const model::group_id& of)
      : objects(of) {}

    [[nodiscard]] std::vector<page> snapshot() {
        state_walk walk{objects, account, at};
        return pages_of(walk);
    }
    command_verdict apply(const command& what) {
        const model::log_index next{at.value() + 1};
        const auto before = objects.held();
        const auto producers = objects.producers.size();
        const auto told = metadata::apply(objects, next, what, nullptr);
        account.settle(before, objects.held());
        account.settle_producers(producers, objects.producers.size());
        // One with a defect is in no log.
        if (told) at = next;
        return told;
    }

    group_objects objects;
    state_account account{byte_count{std::uint64_t{1} << 40U}};
    model::log_index at;
};

// The group that a snapshot's pages make, or null where they make none. In a
// thread.
inline std::unique_ptr<bare_group> loaded(
  const model::group_id& group,
  std::span<const page> written,
  model::log_index at) {
    auto made = std::make_unique<bare_group>(group);
    made->at = at;
    state_load load{made->objects, made->account, at};
    for (const auto& one : written)
        if (
          load.take(
            one.head,
            bytes::fragmented_buffer::copy_of(
              std::span<const char>{one.objects})
              .value()))
            return nullptr;
    if (load.finish().get()) return nullptr;
    load.keep();
    return made;
}

// The objects as a snapshot has them, read where they are.
inline std::string objects_of(const group_objects& of) {
    std::string all;
    const auto put = [&all](const auto&, const auto& object) {
        std::string raw(encoded_bytes(object).value(), '\0');
        codec::wire_writer out{std::span<char>{raw}};
        write(out, object);
        all += raw;
        return true;
    };
    of.topics.each(std::nullopt, put);
    of.topic_ranges.each(std::nullopt, put);
    of.ranges.each(std::nullopt, [&](const auto& id, const range& object) {
        put(id, object);
        for (std::uint32_t i = 0; i != object.segments.size(); ++i) {
            std::string raw(closed_segment_bytes.value(), '\0');
            codec::wire_writer out{std::span<char>{raw}};
            write(out, object.segments[i]);
            all += raw;
        }
        return true;
    });
    of.producers.each(std::nullopt, put);
    return all;
}

// The state's bytes, whatever its log was.
inline std::string bytes_of(std::span<const page> written) {
    std::string all;
    for (const auto& one : written) {
        all += static_cast<char>(one.head.objects);
        all += one.objects;
    }
    return all;
}
inline std::string digest_of(std::span<const page> written) {
    const auto all = bytes_of(written);
    const auto digest = codec::xxh3_128(all.data(), all.size());
    constexpr std::string_view digits = "0123456789abcdef";
    std::string text;
    for (const auto octet : digest) {
        text += digits[octet >> 4U];
        text += digits[octet & 0xfU];
    }
    return text;
}

// Empty where an examination of all vnodes finds what the models say.
inline std::string misexamined(
  std::span<const group_objects* const> vnodes,
  std::span<const state_model* const> models) {
    examination of{vnodes};
    while (of.next()) {
    }
    std::vector<examined_fault> faults{of.faults().begin(), of.faults().end()};
    std::vector<examined_step> owed{of.owed().begin(), of.owed().end()};
    std::vector<examined_fault> expected_faults;
    std::vector<examined_step> expected_owed;
    for (const auto* one : models)
        one->examined(expected_faults, expected_owed);
    const auto text = [](const auto& id) {
        return std::string{id.bytes().begin(), id.bytes().end()};
    };
    const auto fault_key = [&](const examined_fault& one) {
        return std::tuple{
          one.group.number,
          static_cast<int>(one.what),
          text(one.topic),
          text(one.range),
          text(one.producer)};
    };
    const auto step_key = [&](const examined_step& one) {
        return std::tuple{
          static_cast<int>(one.step), text(one.topic), text(one.range)};
    };
    for (auto* list : {&faults, &expected_faults})
        std::ranges::sort(*list, {}, fault_key);
    for (auto* list : {&owed, &expected_owed})
        std::ranges::sort(*list, {}, step_key);
    for (const auto& one : faults)
        if (std::ranges::find(expected_faults, one) == expected_faults.end())
            return "found: " + std::string{to_string(one.what)};
    for (const auto& one : expected_faults)
        if (std::ranges::find(faults, one) == faults.end())
            return "not found: " + std::string{to_string(one.what)};
    if (faults != expected_faults) return "a fault is found twice";
    if (owed != expected_owed) return "the steps that are owed";
    return "";
}

} // namespace kwaque::metadata::testing
