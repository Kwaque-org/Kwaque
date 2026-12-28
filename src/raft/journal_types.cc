#include "src/raft/journal_types.h"

#include "src/base/error.h"

#include <algorithm>
#include <utility>

namespace kwaque::raft {
namespace {
// In order, and each on a broker of its own.
bool distinct(std::span<const voter_key> list) noexcept {
    for (std::size_t i = 1; i < list.size(); ++i)
        if (
          !list[i - 1].canonical_less(list[i])
          || list[i - 1].broker == list[i].broker)
            return false;
    return true;
}
bool contains(std::span<const voter_key> list, const voter_key& key) noexcept {
    return std::find(list.begin(), list.end(), key) != list.end();
}
} // namespace

bool group_configuration::valid(
  std::span<const voter_key> members,
  std::size_t voters,
  std::size_t outgoing,
  std::size_t learners,
  bool auto_leave) noexcept {
    if (
      voters == 0 || voters > maximum_configuration_voters
      || outgoing > maximum_configuration_voters
      || learners > maximum_configuration_voters
      || members.size() < voters + outgoing + learners
      || (auto_leave && outgoing == 0))
        return false;
    for (const auto& key : members)
        if (!is_valid(key)) return false;
    const auto incoming = members.first(voters);
    const auto leaving = members.subspan(voters, outgoing);
    const auto learning = members.subspan(voters + outgoing, learners);
    const auto staged = members.subspan(voters + outgoing + learners);
    for (const auto list : {incoming, leaving, learning, staged})
        if (!distinct(list)) return false;
    for (const auto& learner : learning)
        if (contains(incoming, learner) || contains(leaving, learner))
            return false;
    // What is staged was left out of the learners because it still votes, in
    // the list that goes.
    for (const auto& next : staged)
        if (!contains(leaving, next) || contains(incoming, next)) return false;
    return true;
}
result<group_configuration> group_configuration::make(
  std::vector<voter_key> members,
  std::size_t voters,
  std::size_t outgoing,
  std::size_t learners,
  bool auto_leave) noexcept {
    if (!valid(members, voters, outgoing, learners, auto_leave))
        return failure(errc::invalid_argument);
    return group_configuration{
      std::move(members), voters, outgoing, learners, auto_leave};
}

result<group_configuration> group_configuration::make(const lists& of) {
    std::vector<voter_key> members;
    members.reserve(
      of.voters.size() + of.outgoing.size() + of.learners.size()
      + of.learners_next.size());
    for (const auto* list :
         {&of.voters, &of.outgoing, &of.learners, &of.learners_next})
        members.insert(members.end(), list->begin(), list->end());
    return make(
      std::move(members),
      of.voters.size(),
      of.outgoing.size(),
      of.learners.size(),
      of.auto_leave);
}

result<void>
validate_snapshot_reference(const snapshot_reference& value) noexcept {
    const auto unit = snapshot_page_unit.value();
    constexpr auto file = snapshot_file_pages_max
                          * snapshot_page_bytes_max.value();
    if (
      value.last_index.value() == 0 || value.last_term.value() == 0
      || value.root_digest
           == codec::immutable_object_digest{codec::content_digest{}}
      || value.file_count == 0 || value.file_count > snapshot_files_max
      || value.root_bytes.value() == 0
      || value.root_bytes > snapshot_page_bytes_max
      || value.root_bytes.value() % unit != 0 || value.root_position % unit != 0
      || value.root_position > file - snapshot_page_bytes_max.value()
      || value.state_bytes.value() % unit != 0)
        return failure(errc::invalid_argument);
    // The root ends its file, and is not the first page of the first.
    const auto last = value.root_position + value.root_bytes.value();
    const auto others = value.file_count - 1U;
    if (
      (others == 0 && value.root_position == 0)
      || value.state_bytes.value() < last + others * unit
      || value.state_bytes.value() > last + others * file)
        return failure(errc::invalid_argument);
    return {};
}
} // namespace kwaque::raft
