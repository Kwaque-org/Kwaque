#pragma once

#include "src/base/units.h"
#include "src/bytes/fragmented_buffer.h"
#include "src/raft/journal_types.h"
#include "src/raft/single_voter.h"
#include "src/raft/snapshot_format.h"
#include "src/raft/snapshot_pages.h"
#include "src/raft/snapshot_source.h"
#include "src/raft/tests/journal_harness.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/util/critical_alloc_section.hh>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

namespace kwaque::raft::testing {

// Numbers in a command's bytes and in a page, the low byte first.
inline void put_number(std::string& into, std::uint64_t value) {
    for (std::size_t i = 0; i != 8; ++i)
        into.push_back(static_cast<char>(value >> (8 * i)));
}
inline std::uint64_t number_at(std::string_view from, std::size_t at) {
    std::uint64_t value = 0;
    for (std::size_t i = 8; i-- != 0;)
        value = value << 8U | static_cast<unsigned char>(from[at + i]);
    return value;
}

// A table a group, where a command sets one key. What was done to a table, and
// in what order, is in its sum.
struct table final {
    std::map<std::uint64_t, std::uint64_t> values;
    std::uint64_t commands{0}, sum{0};
    bool operator==(const table&) const = default;

    void set(std::uint64_t key, std::uint64_t value, log_index at) {
        values.insert_or_assign(key, value);
        ++commands;
        sum = (sum ^ (key + 31 * value + 17 * at.value())) * 0x9E3779B97F4A7C15;
    }
};

class table_machine final {
public:
    using result_type = std::uint64_t;
    using grant_type = std::monostate;

    // A command that sets `key`, of at least forty bytes.
    [[nodiscard]] static std::string
    setting(std::uint64_t key, std::uint64_t value, std::size_t bytes = 40) {
        std::string text;
        put_number(text, key);
        put_number(text, value);
        text.resize(std::max<std::size_t>(bytes, text.size()), 'x');
        return text;
    }

    void stamp(const log_command& of) noexcept {
        if (!placed) return;
        // What a case writes down is no part of the driver's acceptance.
        seastar::memory::scoped_critical_alloc_section aside;
        const auto text = text_of(of.data);
        (*placed)[of.group].insert_or_assign(
          of.at.index.value(),
          std::pair{number_at(text, 0), number_at(text, 8)});
    }
    // How many commands the group has had.
    result_type apply(const log_command& of) noexcept {
        const auto text = text_of(of.data);
        auto& group = tables[of.group];
        group.set(number_at(text, 0), number_at(text, 8), of.at.index);
        ++applied;
        return group.commands;
    }

    // The table as it is now, whole: nothing here is about the memory it takes.
    class walk_of final : public snapshot_source {
    public:
        walk_of(table_machine& machine, table of)
          : machine_(machine)
          , of_(std::move(of))
          , at_(of_.values.begin()) {
            ++machine_.walks;
            ++machine_.walked;
        }
        ~walk_of() override { --machine_.walks; }
        walk_of(const walk_of&) = delete;
        walk_of& operator=(const walk_of&) = delete;
        walk_of(walk_of&&) = delete;
        walk_of& operator=(walk_of&&) = delete;
        [[nodiscard]] std::optional<snapshot_objects> next() override {
            ++machine_.filled;
            std::string text;
            if (!std::exchange(begun_, true)) {
                put_number(text, of_.commands);
                put_number(text, of_.sum);
                put_number(text, of_.values.size());
                return snapshot_objects{
                  snapshot_class::group_state, 1, 24, 0, bytes_of(text)};
            }
            const auto first = given_;
            for (std::size_t i = 0;
                 i != machine_.objects_a_page && at_ != of_.values.end();
                 ++i, ++at_, ++given_) {
                put_number(text, at_->first);
                put_number(text, at_->second);
            }
            if (given_ == first) return std::nullopt;
            return snapshot_objects{
              snapshot_class::ranges,
              static_cast<std::uint32_t>(given_ - first),
              16,
              first,
              bytes_of(text)};
        }

    private:
        table_machine& machine_;
        table of_;
        std::map<std::uint64_t, std::uint64_t>::const_iterator at_;
        std::uint64_t given_{0};
        bool begun_{false};
    };
    [[nodiscard]] std::unique_ptr<snapshot_source> walk(group_id group) {
        return std::make_unique<walk_of>(*this, tables[group]);
    }
    [[nodiscard]] byte_count state_bytes(group_id group) const noexcept {
        const auto held = tables.find(group);
        return byte_count{
          held == tables.end() ? 0 : 24 + 16 * held->second.values.size()};
    }
    seastar::future<runtime::result<void>>
    restore(group_id group, snapshot_pages& pages) {
        const auto other = [] {
            return runtime::failure(
              runtime::operation_error{
                errc::malformed_data, runtime::operation_kind::journal});
        };
        table read;
        std::uint64_t values = 0;
        for (;;) {
            const auto page = co_await pages.next();
            if (!page) co_return runtime::failure(page.error());
            if (!*page) break;
            const auto text = text_of((*page)->objects);
            if ((*page)->head.objects == snapshot_class::group_state) {
                read.commands = number_at(text, 0);
                read.sum = number_at(text, 8);
                values = number_at(text, 16);
                continue;
            }
            if ((*page)->head.first != read.values.size()) co_return other();
            for (std::size_t at = 0; at != text.size(); at += 16)
                read.values.emplace_hint(
                  read.values.end(),
                  number_at(text, at),
                  number_at(text, at + 8));
        }
        if (read.values.size() != values) co_return other();
        tables.insert_or_assign(group, std::move(read));
        ++restored;
        co_return runtime::result<void>{};
    }

    // Where each command was placed as it was accepted, for a case that asks:
    // its key and value by its index, those lost since among them.
    using places = std::map<
      group_id,
      std::map<std::uint64_t, std::pair<std::uint64_t, std::uint64_t>>>;
    places* placed{nullptr};

    std::map<group_id, table> tables;
    std::size_t objects_a_page{4088};
    // Walks that are open, those begun, pages they filled, groups given back by
    // a snapshot, and commands applied.
    std::uint64_t walks{0}, walked{0}, filled{0}, restored{0}, applied{0};
};
static_assert(log_machine<table_machine>);

} // namespace kwaque::raft::testing
