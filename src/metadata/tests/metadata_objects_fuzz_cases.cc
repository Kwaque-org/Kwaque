#include "src/metadata/tests/metadata_objects_fuzz_cases.h"

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/codec/error.h"
#include "src/codec/wire.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_manifest.h"
#include "src/metadata/objects_range.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/state_account.h"
#include "src/metadata/state_load.h"
#include "src/metadata/state_walk.h"
#include "src/metadata/tests/group_fixture.h"
#include "src/model/identity.h"
#include "src/model/metadata_group.h"
#include "src/raft/snapshot_format.h"
#include "src/runtime/testing/fuzz_verdict.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kwaque::metadata::testing {
namespace {
bytes::fragmented_buffer buffer(std::string_view data) {
    return bytes::fragmented_buffer::copy_of(
             std::span<const char>{data.data(), data.size()})
      .value();
}

// Whatever is read is written as the same bytes, and nothing is refused for
// another reason than what it says.
std::string_view of_command(std::string_view wire) {
    const auto read = decode_command(buffer(wire));
    if (!read)
        return read.error().code() == errc::malformed_data
                   || read.error().code() == errc::unsupported_format
                 ? std::string_view{}
                 : "error";
    const auto again = encode_command(*read);
    if (!again) return "asymmetric";
    return flat(*again) == wire ? std::string_view{} : "ignored";
}
// One of a fixed width.
template<typename Object>
std::string_view
of_row(const codec::result<Object>& read, std::string_view wire) {
    if (!read)
        return read.error().code() == errc::malformed_data ? std::string_view{}
                                                           : "error";
    std::string again(wire.size(), '?');
    codec::wire_writer out{std::span{again}};
    write(out, *read);
    return again == wire ? std::string_view{} : "ignored";
}
template<typename Object>
std::string_view
of_object(const codec::result<Object>& read, std::string_view wire) {
    if (read && encoded_bytes(*read).value() != wire.size()) return "size";
    return of_row(read, wire);
}

// The objects of a snapshot that is taken are those that a walk gives again,
// whose pages are taken too, and one that is not leaves nothing charged.
std::string_view of_snapshot(std::string_view wire) {
    const held_group first;
    const model::log_index at{9};
    state_account account{byte_count{std::uint64_t{1} << 40U}};
    group_objects held{first.objects.group};
    held.self = first.objects.self;
    // Later than all that the seeds say.
    held.self->last_proposed_at = model::served_time{std::uint64_t{1} << 62U};
    std::vector<page> given_pages;
    for (auto left = wire; left.size() >= 4;) {
        const auto octet = [&](std::size_t i) {
            return static_cast<std::uint8_t>(left[i]);
        };
        const auto of = static_cast<raft::snapshot_class>(octet(0));
        const auto size = std::size_t{octet(2)} | std::size_t{octet(3)} << 8U;
        // A page that its decoder gives out has its objects whole.
        const auto width = static_cast<std::uint32_t>(
          of == raft::snapshot_class::topic_ranges ? topic_range_bytes.value()
          : of == raft::snapshot_class::producers  ? producer_bytes.value()
                                                   : 0);
        if (
          left.size() - 4 < size || octet(1) == 0
          || (width != 0 && size != std::size_t{octet(1)} * width))
            return {};
        std::uint64_t before = 0;
        if (!given_pages.empty() && given_pages.back().head.objects == of)
            before = given_pages.back().head.first
                     + given_pages.back().head.count;
        given_pages.push_back(
          {{.objects = of,
            .place = {0, static_cast<std::uint32_t>(given_pages.size() + 1)},
            .count = octet(1),
            .width = width,
            .first = before},
           std::string{left.substr(4, size)}});
        left.remove_prefix(4 + size);
    }
    const auto load = [&account,
                       at](group_objects& into, const std::vector<page>& of) {
        state_load loading{into, account, at};
        std::optional<snapshot_defect> why;
        for (const auto& one : of)
            if (!why) why = loading.take(one.head, buffer(one.objects));
        if (!why) why = loading.finish().get();
        if (!why) loading.keep();
        return !why;
    };
    if (!load(held, given_pages))
        return account.held().value() == 0 ? std::string_view{} : "charged";
    if (account.held().value() != held.held()) return "charge";
    std::vector<page> walked;
    {
        state_walk walk{held, account, at};
        walked = pages_of(walk);
    }
    std::string given, taken;
    for (const auto& one : given_pages)
        given += one.objects;
    for (std::size_t i = 1; i < walked.size(); ++i)
        taken += walked[i].objects;
    if (given != taken) return "walked";
    group_objects again{first.objects.group};
    if (!load(again, walked)) return "refused";
    return {};
}
} // namespace

std::string_view check_objects_case(std::span<const std::uint8_t> input) {
    if (input.empty()) return {};
    const std::string text{input.begin() + 1, input.end()};
    switch (static_cast<fuzzed>(input.front() % fuzzed_count)) {
    case fuzzed::command:
        return of_command(text);
    case fuzzed::topic:
        return of_object(read_topic(text), text);
    case fuzzed::topic_range:
        if (text.size() != topic_range_bytes.value()) return {};
        return of_object(
          read_topic_range(
            std::span{std::as_const(text)}.first<topic_range_bytes.value()>()),
          text);
    case fuzzed::range:
        return of_object(read_range(text), text);
    case fuzzed::snapshot:
        return of_snapshot(text);
    case fuzzed::closed_segment:
        if (text.size() != closed_segment_bytes.value()) return {};
        return of_row(
          read_closed_segment(
            std::span{std::as_const(text)}
              .first<closed_segment_bytes.value()>()),
          text);
    case fuzzed::manifest_run:
        if (text.size() != manifest_run_bytes.value()) return {};
        return of_row(
          read_manifest_run(
            std::span{std::as_const(text)}.first<manifest_run_bytes.value()>()),
          text);
    case fuzzed::producer:
        if (text.size() != producer_bytes.value()) return {};
        return of_object(
          read_producer(
            std::span{std::as_const(text)}.first<producer_bytes.value()>()),
          text);
    case fuzzed::group_state:
        for (const auto kind :
             {model::group_kind::vnode, model::group_kind::shard_catalog}) {
            const model::group_id group{kind, 0};
            const auto read = decode_group_state(group, buffer(text));
            if (!read) continue;
            const auto again = encode_group_state(group, *read);
            if (!again) return "asymmetric";
            if (flat(*again) != text) return "ignored";
        }
        return {};
    }
    return {};
}

void exercise_objects_case(std::span<const std::uint8_t> input) {
    if (input.size() > metadata_objects_fuzz_max_input) return;
    const auto broke = check_objects_case(input);
    if (!broke.empty())
        runtime::testing::fail_fuzz_verdict(
          broke, std::to_string(input.front() % fuzzed_count));
}
} // namespace kwaque::metadata::testing
