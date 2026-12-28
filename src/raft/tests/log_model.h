#pragma once

#include "src/raft/group_log.h"
#include "src/raft/journal_format.h"
#include "src/raft/journal_types.h"
#include "src/raft/tests/journal_harness.h"

#include <seastar/core/abort_source.hh>

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

// A group's log as plain values, by the rules a caller of the journal relies
// on, and the comparison of a journal's group with it.
namespace kwaque::raft::testing {

class log_model final {
public:
    explicit log_model(group_id id) noexcept
      : id_(id) {}

    void put(const hard_state& state) {
        state_ = state;
        raise_commit();
    }
    // Replaces from `first` on.
    void append(std::uint64_t first, const std::vector<stated_entry>& entries) {
        if (first < first_ || first > last() + 1)
            throw std::logic_error("a case appends past a gap");
        log_.erase(
          log_.begin() + static_cast<std::ptrdiff_t>(first - first_),
          log_.end());
        for (auto at = first; const auto& entry : entries) {
            const auto before = chain(at - 1);
            log_.push_back({entry, folded(entry, at, before)});
            ++at;
        }
    }
    // Of the entries up to `index`, as the group would take it.
    [[nodiscard]] snapshot_marker taken(std::uint64_t index) const {
        return {
          id_,
          snapshot_marker_kind::taken,
          reference(index, *term(index)),
          chain(index),
          *configuration_at(index)};
    }
    void mark(const snapshot_marker& marker) {
        snapshot_ = marker;
        raise_commit();
        if (marker.kind == snapshot_marker_kind::taken) return;
        log_.clear();
        first_ = marker.snapshot.last_index.value() + 1;
        prior_term_ = marker.snapshot.last_term.value();
        prior_chain_ = marker.chain;
    }
    void compact(std::uint64_t index) {
        const auto term_there = *term(index);
        const auto chain_there = chain(index);
        log_.erase(
          log_.begin(),
          log_.begin() + static_cast<std::ptrdiff_t>(index + 1 - first_));
        first_ = index + 1;
        prior_term_ = term_there;
        prior_chain_ = chain_there;
    }

    [[nodiscard]] std::uint64_t first() const noexcept { return first_; }
    [[nodiscard]] std::uint64_t last() const noexcept {
        return first_ + log_.size() - 1;
    }
    [[nodiscard]] std::optional<std::uint64_t> term(std::uint64_t index) const {
        if (index + 1 == first_) return prior_term_;
        if (index < first_ || index > last()) return std::nullopt;
        return log_[index - first_].stated.term;
    }
    [[nodiscard]] entry_chain chain(std::uint64_t index) const {
        return index + 1 == first_ ? prior_chain_ : log_[index - first_].chain;
    }
    [[nodiscard]] std::optional<group_configuration>
    configuration_at(std::uint64_t index) const {
        for (auto at = index; at >= first_ && at != 0; --at) {
            const auto& entry = log_[at - first_].stated;
            if (entry.kind == entry_kind::configuration)
                return must(decode_configuration_entry(bytes_of(entry.data)));
        }
        if (snapshot_ && snapshot_->snapshot.last_index.value() <= index)
            return snapshot_->configuration;
        return std::nullopt;
    }
    [[nodiscard]] const stated_entry& entry(std::uint64_t index) const {
        return log_[index - first_].stated;
    }
    // What the entries retained take in a record.
    [[nodiscard]] std::uint64_t bytes() const {
        std::uint64_t total = 0;
        for (const auto& held : log_)
            total += journal_entry_bytes(held.stated.data.size());
        return total;
    }
    // Every entry retained.
    [[nodiscard]] std::vector<stated_entry> entries() const {
        std::vector<stated_entry> all;
        for (const auto& held : log_)
            all.push_back(held.stated);
        return all;
    }
    [[nodiscard]] const std::optional<hard_state>& state() const noexcept {
        return state_;
    }
    [[nodiscard]] const std::optional<snapshot_marker>&
    snapshot() const noexcept {
        return snapshot_;
    }
    // What the journal keeps of it.
    [[nodiscard]] std::optional<durable_snapshot> durable() const {
        if (!snapshot_) return std::nullopt;
        return durable_snapshot{
          snapshot_->snapshot, snapshot_->chain, snapshot_->configuration};
    }

private:
    struct held final {
        stated_entry stated;
        entry_chain chain;
    };
    void raise_commit() {
        if (snapshot_ && state_)
            state_->commit = std::max(
              state_->commit, snapshot_->snapshot.last_index);
    }
    static entry_chain
    folded(const stated_entry& entry, std::uint64_t index, entry_chain before) {
        seastar::abort_source never;
        codec::cooperative_work work{codec::limits::defaults(), never};
        const auto data = bytes_of(entry.data);
        const std::array views{
          journal_entry_view{log_term{entry.term}, entry.kind, &data}};
        return must(
          fold_journal_entries(views, log_index{index}, before, work).get());
    }

    group_id id_;
    std::optional<hard_state> state_;
    std::optional<snapshot_marker> snapshot_;
    std::uint64_t first_{1}, prior_term_{0};
    entry_chain prior_chain_{empty_chain};
    std::vector<held> log_;
};

// What differs between a group and its model, or nothing; its entries, read
// back from the device, only with `entries`. The group has nothing accepted
// that is not durable.
template<typename Shard>
std::string difference(
  Shard& shard,
  const group_log_ptr& group,
  const log_model& model,
  bool entries = true) {
    const auto at = [](const char* what, std::uint64_t index) {
        return std::string{what} + " at " + std::to_string(index);
    };
    if (group->first_index().value() != model.first()) return "first index";
    if (group->last_index().value() != model.last()) return "last index";
    if (group->state() != model.state()) return "hard state";
    if (group->snapshot() != model.durable()) return "snapshot";
    const auto first = model.first(), last = model.last();
    for (auto index = first < 3 ? 0 : first - 3; index <= last + 2; ++index) {
        const auto held = group->term(log_index{index});
        const auto stated = model.term(index);
        if (held.has_value() != stated.has_value()) return at("term", index);
        if (held && held->value() != *stated) return at("term", index);
        const auto absent = index + 1 < first ? log_absence::compacted
                                              : log_absence::unavailable;
        if (!held && held.error() != absent) return at("absent term", index);
    }
    const auto from = model.snapshot()
                        ? model.snapshot()->snapshot.last_index.value()
                        : 1;
    for (auto index = from; index <= last; ++index) {
        const auto held = group->configuration_at(log_index{index});
        const auto stated = model.configuration_at(index);
        if (
          held.has_value() != stated.has_value() || (held && **held != *stated))
            return at("configuration", index);
    }
    const log_point end{log_term{*model.term(last)}, log_index{last}};
    if (group->durable() != end) return "durable end";
    if (group->last_chain() != model.chain(last)) return "chain";
    if (!entries) return {};
    seastar::abort_source never;
    codec::cooperative_work work{codec::limits::defaults(), never};
    for (auto index = first; index <= last;) {
        // As much as a read's budget holds at once.
        const auto read = must(shard.done(shard.log->entries(
          group,
          log_index{index},
          log_index{last + 1},
          byte_count{256_KiB},
          *shard.reads,
          work)));
        if (read.end != journal_read_end::read || read.entries.empty())
            return at("a read", index);
        for (const auto& entry : read.entries) {
            const stated_entry held{
              entry.term.value(), entry.kind, text_of(entry.data)};
            if (held != model.entry(index)) return at("entry", index);
            ++index;
        }
    }
    return {};
}

} // namespace kwaque::raft::testing
