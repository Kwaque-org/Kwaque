#include "src/raft/group_log.h"

#include "src/base/error.h"
#include "src/base/invariant.h"
#include "src/raft/journal_error.h"

#include <algorithm>
#include <concepts>
#include <limits>
#include <ranges>
#include <type_traits>
#include <utility>

namespace kwaque::raft {
namespace {
constexpr log_index every_index{std::numeric_limits<std::uint64_t>::max()};

void add(byte_count& to, byte_count more) noexcept {
    to = byte_count{to.value() + more.value()};
}

// What a snapshot holds was committed, whether or not a hard state says so yet.
void raise_commit(std::optional<hard_state>& state, log_index to) noexcept {
    if (state && state->commit < to) state->commit = to;
}
} // namespace

group_log::~group_log() {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-SETTLED"},
      pending_.empty(),
      "a group was destroyed with accepted changes not reported");
}

log_answer<log_term> group_log::term(log_index index) const noexcept {
    if (index > last_) return std::unexpected(log_absence::unavailable);
    if (index == previous(first_)) return prior_term_;
    if (index < first_) return std::unexpected(log_absence::compacted);
    return terms_.at_or_before(index)->value;
}

log_answer<const group_configuration*>
group_log::configuration_at(log_index index) const noexcept {
    if (index > last_) return std::unexpected(log_absence::unavailable);
    if (snapshot_ && index < snapshot_->snapshot.last_index)
        return std::unexpected(log_absence::compacted);
    const auto* place = configurations_.at_or_before(index);
    if (!place) return std::unexpected(log_absence::unavailable);
    return &place->value;
}

log_point group_log::durable() const noexcept {
    auto index = last_;
    if (replacing_ != 0) {
        for (const auto& change : pending_) {
            if (std::holds_alternative<appended_entries>(change.what)) {
                // What is carried stays where it was until that is reported.
                if (change.replaces && !change.carries())
                    index = std::min(index, previous(change.first));
            } else if (
              const auto* marker = std::get_if<marked_snapshot>(&change.what);
              std::holds_alternative<group_clean>(change.what)
              || (marker && (*marker)->kind == snapshot_marker_kind::installed)) {
                index = previous(first_);
            }
        }
    }
    return {*term(index), index};
}

void group_log::open_with(hard_state state) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-OPENING"},
      !opening_ && is_valid(state) && accepted_.state
        && state.replica == accepted_.state->replica
        && state.term >= accepted_.state->term,
      "a group was opened twice, as another replica or in an older term");
    opening_ = state;
    opens_ = true;
}

void group_log::begin_check() noexcept {
    checked_ = accepted_;
    if (opens_) checked_.state = opening_;
    checked_.kept = durable().index;
}

std::optional<std::pair<log_point, entry_chain>>
group_log::anchor(const accepted& view, log_index index) const noexcept {
    if (index == view.snapshot.index)
        return std::pair{view.snapshot, view.snapshot_chain};
    const auto at = term(index);
    const auto link = chain_before(next(index)).known;
    if (!at || !link) return std::nullopt;
    return std::pair{log_point{*at, index}, link->chain};
}

runtime::result<void>
group_log::take(accepted& view, const hard_state& state) noexcept {
    if (!is_valid(state) || view.left) return refused(errc::invalid_argument);
    if (view.state) {
        const auto& before = *view.state;
        const bool votes_again = state.term == before.term && before.vote
                                 && state.vote != before.vote;
        if (
          state.replica != before.replica || state.term < before.term
          || votes_again)
            return refused(errc::invalid_argument);
    }
    view.state = state;
    return {};
}

void group_log::apply(log_index index) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-APPLIED"},
      index == next(applied_) && index <= last_,
      "a machine was given an entry twice, past a gap or before it was "
      "durable");
    applied_ = index;
}

std::uint64_t group_log::retained(std::uint64_t most) const noexcept {
    std::uint64_t bytes = 0;
    for (const auto* record = first_record(); record && bytes <= most;
         record = records_.after(record->from))
        bytes += record->value.bytes - record->value.padding
                 - journal_entries_record_bytes;
    return bytes;
}

runtime::result<void>
group_log::take(accepted& view, const appended_entries& append) const noexcept {
    const auto& entries = append.entries;
    const auto first = append.first.value_or(next(view.last));
    if (
      entries.empty() || entries.back().term > view.state->term
      || first.value() > every_index.value() - entries.size())
        return refused(errc::invalid_argument);
    if (append.carried) {
        // It has to be the log it was read from, whole, and with nothing on its
        // way that replaces some of it or goes on past it.
        if (
          *append.carried != replacements_ || first != view.first
          || first.value() + entries.size() != next(view.last).value()
          || view.kept != view.last)
            return refused(errc::invalid_argument);
        return {};
    }
    // What is committed is replaced by nothing, and what a snapshot holds is.
    if (first <= std::max(view.snapshot.index, view.state->commit))
        return refused(errc::invalid_argument);
    // Its caller cannot tell what was accepted before it.
    if (first > view.last && entries.front().term < view.last_term)
        return refused(errc::invalid_argument);
    view.last = log_index{first.value() + entries.size() - 1};
    view.last_term = entries.back().term;
    if (first <= view.kept) view.kept = previous(first);
    return {};
}

runtime::result<void>
group_log::take(accepted& view, const marked_snapshot& marked) const noexcept {
    const auto& marker = *marked;
    const log_point at{marker.snapshot.last_term, marker.snapshot.last_index};
    if (at.index <= view.snapshot.index) return refused(errc::invalid_argument);
    if (marker.kind == snapshot_marker_kind::installed) {
        if (at.term > view.state->term) return refused(errc::invalid_argument);
        view.first = next(at.index);
        view.last = at.index;
        view.last_term = at.term;
        view.kept = log_index{};
    } else {
        // Of entries applied, which are durable and stay.
        if (at.index > std::min(view.kept, applied_))
            return refused(errc::invalid_argument);
        const auto held = configuration_at(at.index);
        const auto link = chain_before(next(at.index)).known;
        if (
          term(at.index) != at.term || !held || **held != marker.configuration
          || (link && link->chain != marker.chain))
            return refused(errc::invalid_argument);
    }
    view.snapshot = at;
    view.snapshot_chain = marker.chain;
    return {};
}

runtime::result<void> group_log::take(
  accepted& view, const group_compaction& compaction) const noexcept {
    // Entries leave a log only once a snapshot holds them.
    if (
      compaction.index < view.first || compaction.index > view.snapshot.index
      || !anchor(view, compaction.index))
        return refused(errc::invalid_argument);
    view.first = next(compaction.index);
    return {};
}

runtime::result<void>
group_log::take(accepted& view, const group_clean&) noexcept {
    view = accepted{};
    view.left = true;
    return {};
}

runtime::result<void> group_log::advance(
  accepted& view, const journal_change& change) const noexcept {
    // Nothing but a hard state makes a group.
    if (!view.state && !std::holds_alternative<hard_state>(change.what))
        return refused(errc::invalid_argument);
    return std::visit(
      [&](const auto& what) noexcept { return take(view, what); }, change.what);
}

runtime::result<void> group_log::check(const journal_change& change) noexcept {
    return advance(checked_, change);
}
runtime::result<void> group_log::end_check() const noexcept {
    // Nor may it end before its snapshot, whose entries were committed too.
    if (
      checked_.state
      && std::max(checked_.state->commit, checked_.snapshot.index)
           > checked_.last)
        return refused(errc::invalid_argument);
    return {};
}

chain_source group_log::chain_before(log_index first) const noexcept {
    const auto before = previous(first);
    // An accepted change says it before the log does, the latest first.
    for (const auto& change : std::views::reverse(pending_)) {
        if (const auto* append = std::get_if<appended_entries>(&change.what)) {
            if (before >= change.first && !change.carries())
                return {
                  .accepted = append
                                ->entries[before.value() - change.first.value()]
                                .term};
        } else if (
          const auto* marker = std::get_if<marked_snapshot>(&change.what);
          marker && (*marker)->kind == snapshot_marker_kind::installed) {
            if (before == (*marker)->snapshot.last_index)
                return {
                  .known = chain_source::link{
                    (*marker)->snapshot.last_term, (*marker)->chain}};
            return {};
        }
    }
    const auto known = [&](entry_chain chain) noexcept {
        return chain_source{.known = chain_source::link{*term(before), chain}};
    };
    if (before == previous(first_)) return known(prior_chain_);
    if (before == last_ && last_chain_) return known(*last_chain_);
    const auto* record = records_.at_or_before(first);
    if (record && record->from == first) return known(record->value.before);
    return {.inside = record};
}

void group_log::accept(journal_change& change) noexcept {
    if (std::exchange(opens_, false)) {
        change.opens = true;
        accepted_.state = opening_;
    }
    if (const auto* append = std::get_if<appended_entries>(&change.what)) {
        change.first = append->first.value_or(next(accepted_.last));
        change.replaces = change.first <= accepted_.last;
        const auto term = append->entries.front().term;
        bool sound = change.first >= accepted_.first
                     && change.first <= next(accepted_.last);
        if (sound && !change.replaces) {
            sound = term >= accepted_.last_term;
        } else if (sound) {
            const auto source = chain_before(change.first);
            if (source.known) {
                change.previous = source.known->chain;
                sound = term >= source.known->term;
            } else if (source.inside) {
                sound = change.previous
                        && term >= *this->term(previous(change.first));
            } else {
                change.previous.reset();
                sound = term >= source.accepted;
            }
        }
        KWAQUE_INVARIANT(
          invariant_id{"KQ-GROUP-LOG-APPEND"},
          sound,
          "entries were appended past a gap, in the compacted part of a log, "
          "in an older term or without the chain before them");
        for (auto& place : change.terms)
            place->from = log_index{change.first.value() + place->from.value()};
        for (auto& place : change.configurations)
            place->from = log_index{change.first.value() + place->from.value()};
    } else if (auto* compacted = std::get_if<group_compaction>(&change.what)) {
        // A marker accepted before it in the same batch may be what tells it.
        if (const auto kept = anchor(accepted_, compacted->index)) {
            compacted->term = kept->first.term;
            compacted->chain = kept->second;
        }
    }
    const auto* marker = std::get_if<marked_snapshot>(&change.what);
    if (
      change.replaces || std::holds_alternative<group_clean>(change.what)
      || (marker && (*marker)->kind == snapshot_marker_kind::installed)) {
        change.replaces = true;
        // What is carried is the log's own.
        if (!change.carries()) ++replacing_;
    }
    accepted_.kept = durable().index;
    const auto advanced = advance(accepted_, change);
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-ACCEPT"},
      advanced.has_value(),
      "a change that its group refuses was accepted");
    pending_.push_back(change);
}

void group_log::truncate(log_index from, byte_count& freed) noexcept {
    records_.truncate_new(
      from, [&](const auto&) noexcept { drop(record_place_charge, freed); });
    terms_.truncate_new(
      from, [&](const auto&) noexcept { drop(term_place_charge, freed); });
    configurations_.truncate_new(from, [&](const auto& gone) noexcept {
        drop(configuration_place_charge(gone.value), freed);
    });
}

void group_log::take_durable(
  journal_change& change, byte_count& freed) noexcept {
    const auto& entries = std::get<appended_entries>(change.what).entries;
    if (change.replaces) {
        if (change.first <= last_ && !change.carries()) ++replacements_;
        truncate(change.first, freed);
    }
    // The first retained entry's term always has a place of its own: whatever
    // is in force before it may be of entries that left.
    auto place = change.terms.begin();
    if (
      change.first != first_
      && terms_.at_or_before(previous(change.first))->value
           == (*place)->value) {
        add(freed, term_place_charge);
        ++place;
    }
    for (; place != change.terms.end(); ++place) {
        hold(term_place_charge);
        terms_.add(std::move(*place));
    }
    for (std::size_t i = 0; i != change.records.size(); ++i) {
        if (i < change.records_begun) {
            hold(record_place_charge);
            records_.add(std::move(change.records[i]));
        } else {
            add(freed, record_place_charge);
        }
    }
    for (auto& configured : change.configurations) {
        hold(configuration_place_charge(configured->value));
        configurations_.add(std::move(configured));
    }
    last_ = log_index{change.first.value() + entries.size() - 1};
    last_term_ = entries.back().term;
    last_chain_ = change.chain;
}

byte_count group_log::settle(journal_change& change) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-ORDER"},
      !pending_.empty() && &pending_.front() == &change,
      "a group's changes were reported out of order");
    pending_.pop_front();
    if (change.replaces && !change.carries()) --replacing_;
    if (change.opens) {
        state_ = std::exchange(opening_, std::nullopt);
        if (snapshot_) raise_commit(state_, snapshot_->snapshot.last_index);
    }
    byte_count freed;
    std::visit(
      [&]<typename T>(T& what) noexcept {
          if constexpr (std::same_as<T, hard_state>) {
              state_ = what;
              if (snapshot_)
                  raise_commit(state_, snapshot_->snapshot.last_index);
          } else if constexpr (std::same_as<T, appended_entries>) {
              take_durable(change, freed);
          } else if constexpr (std::same_as<T, marked_snapshot>) {
              auto& marker = *what;
              if (marker.kind == snapshot_marker_kind::installed) {
                  const auto at = marker.snapshot.last_index;
                  ++replacements_;
                  truncate(next(at), freed);
                  configurations_.truncate_new(
                    at, [&](const auto& gone) noexcept {
                        drop(configuration_place_charge(gone.value), freed);
                    });
                  change.configurations.front()->from = at;
                  hold(configuration_place_charge(
                    change.configurations.front()->value));
                  configurations_.add(std::move(change.configurations.front()));
                  first_ = next(at);
                  last_ = applied_ = at;
                  last_term_ = prior_term_ = marker.snapshot.last_term;
                  last_chain_ = prior_chain_ = marker.chain;
              }
              raise_commit(state_, marker.snapshot.last_index);
              snapshot_ = durable_snapshot{
                marker.snapshot, marker.chain, std::move(marker.configuration)};
          } else if constexpr (std::same_as<T, group_compaction>) {
              first_ = next(what.index);
              prior_term_ = what.term;
              prior_chain_ = what.chain;
          } else {
              ++replacements_;
              state_.reset();
              snapshot_.reset();
              first_ = log_index{1};
              last_ = log_index{};
              last_term_ = prior_term_ = log_term{};
              last_chain_ = prior_chain_ = empty_chain;
          }
      },
      change.what);
    change.records.clear();
    change.terms.clear();
    change.configurations.clear();
    change.durable = durable();
    return freed;
}

group_summary group_log::summary() const {
    return {
      .group = id_,
      .state = *state_,
      .first_index = first_,
      .last_index = last_,
      .last_term = last_term_,
      .last_chain = *last_chain_,
      .prior_term = prior_term_,
      .prior_chain = prior_chain_,
      .snapshot = snapshot_ ? std::optional{snapshot_->snapshot} : std::nullopt,
      .configuration = snapshot_ ? std::optional{snapshot_->configuration}
                                 : std::nullopt};
}

void group_log::restore(
  base from, configuration_history::place_ptr configuration) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-RESTORE"},
      !state_ && pending_.empty() && records_.empty() && from.first.value() != 0
        && from.snapshot.has_value() == bool(configuration),
      "a group was restored that has a log, or without what its log goes on "
      "from");
    state_ = from.state;
    snapshot_ = std::move(from.snapshot);
    if (snapshot_) raise_commit(state_, snapshot_->snapshot.last_index);
    first_ = from.first;
    last_ = previous(from.first);
    last_term_ = prior_term_ = from.prior_term;
    last_chain_ = prior_chain_ = from.prior_chain;
    // In force before every entry kept, and answered for from the snapshot's
    // last index on.
    if (configuration) {
        configuration->from = last_;
        hold(configuration_place_charge(configuration->value));
        configurations_.add(std::move(configuration));
    }
}

byte_count group_log::replay(journal_change& change) noexcept {
    KWAQUE_INVARIANT(
      invariant_id{"KQ-GROUP-LOG-REPLAY"},
      change.first >= first_ && change.first <= next(last_)
        && change.records.size() == 1 && !change.terms.empty() && change.chain,
      "entries were read back past a gap or before the log");
    change.replaces = change.first <= last_;
    change.records_begun = 1;
    byte_count freed;
    take_durable(change, freed);
    change.records.clear();
    change.terms.clear();
    change.configurations.clear();
    return freed;
}

byte_count group_log::cut_back(
  log_index from, log_term last_term, entry_chain last_chain) noexcept {
    byte_count freed;
    truncate(from, freed);
    last_ = previous(from);
    last_term_ = last_term;
    last_chain_ = last_chain;
    return freed;
}

void group_log::restored(log_index applied) noexcept {
    applied_ = applied;
    accepted_ = {
      .state = state_,
      .first = first_,
      .last = last_,
      .last_term = last_term_,
      .snapshot
      = snapshot_
          ? log_point{snapshot_->snapshot.last_term, snapshot_->snapshot.last_index}
          : log_point{},
      .snapshot_chain = snapshot_ ? snapshot_->chain : empty_chain,
      .kept = last_};
}

void group_log::abandon(journal_change& change) noexcept {
    pending_.erase(pending_.iterator_to(change));
    if (change.replaces && !change.carries()) --replacing_;
}

bool group_log::trim(std::size_t most, byte_count& freed) noexcept {
    const auto record = [&](const auto&) noexcept {
        drop(record_place_charge, freed);
    };
    const auto term = [&](const auto&) noexcept {
        drop(term_place_charge, freed);
    };
    const auto configured = [&](const auto& gone) noexcept {
        drop(configuration_place_charge(gone.value), freed);
    };
    if (!state_) {
        const bool records = records_.drop_before(every_index, most, record);
        const bool terms = terms_.drop_before(every_index, most, term);
        return configurations_.drop_before(every_index, most, configured)
               && records && terms;
    }
    bool done = true;
    if (last_ < first_) {
        done = records_.drop_before(first_, most, record) && done;
        done = terms_.drop_before(first_, most, term) && done;
    } else {
        done = records_.truncate_old(first_, most, record) && done;
        done = terms_.truncate_old(first_, most, term) && done;
    }
    if (snapshot_)
        done = configurations_.truncate_old(
                 snapshot_->snapshot.last_index, most, configured)
               && done;
    return done;
}

} // namespace kwaque::raft
