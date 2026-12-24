#include "src/storage/recovery_inventory.h"

#include "src/storage/wal_scan.h"
#include "src/storage/workload_budget.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

namespace kwaque::storage {

std::optional<std::uint32_t>
recovery_inventory::find(const segment_context& segment) const noexcept {
    const auto at = std::lower_bound(
      order.begin(),
      order.end(),
      segment,
      [this](std::uint32_t index, const segment_context& value) {
          return entries[index].history.segment.canonical_less(value);
      });
    if (at == order.end() || entries[*at].history.segment != segment)
        return std::nullopt;
    return *at;
}

bool recovery_decision_retired(
  const recovery_decision_record& found,
  const recovery_entry* listed,
  table_view<local_checkpoint_entry> durable) noexcept {
    const auto& value = found.value;
    const bool discard = value.action == local_recovery_action::discard;
    if (discard) {
        auto entry = std::lower_bound(
          durable.begin(),
          durable.end(),
          value.segment,
          [](const local_checkpoint_entry& at, const segment_context& wanted) {
              return at.segment.canonical_less(wanted);
          });
        for (; entry != durable.end() && entry->segment == value.segment;
             ++entry)
            if (
              entry->disposition
                == local_checkpoint_disposition::authorized_discard
              && entry->locator == found.pin.sequence.value())
                return false;
    }
    if (!listed) return true;
    switch (listed->state) {
    case recovery_entry_state::deleting:
    case recovery_entry_state::gone:
        return true;
    case recovery_entry_state::target:
        if (listed->publication.state == local_object_state::sealed)
            return true;
        break;
    case recovery_entry_state::sealing:
    case recovery_entry_state::prepared:
    case recovery_entry_state::unavailable:
        break;
    }
    return discard;
}

namespace detail {
runtime::result<std::optional<recovery_decision_pin>> pending_recovery_seal(
  const local_object_publication& publication,
  table_view<recovery_decision_record> decisions) noexcept {
    const recovery_decision_record* found = nullptr;
    for (const auto& stored : decisions) {
        const auto& value = stored.value;
        if (
          value.segment != publication.segment
          || value.action != local_recovery_action::seal_at)
            continue;
        if (!found) {
            found = &stored;
            continue;
        }
        // One segment is sealed at one end, by one owner decision.
        if (
          value.target_position != found->value.target_position
          || value.owner_decision_id != found->value.owner_decision_id
          || value.prepare_digest != found->value.prepare_digest)
            return runtime::failure(path_error(errc::wrong_context));
        if (stored.pin.sequence < found->pin.sequence) found = &stored;
    }
    if (!found) return std::optional<recovery_decision_pin>{};
    switch (publication.state) {
    case local_object_state::active:
    case local_object_state::recovering:
        return std::optional{found->pin};
    case local_object_state::sealed:
        // An earlier attempt finished at the decided end.
        if (
          publication.boundary
          && publication.boundary->position() == found->value.target_position)
            return std::optional<recovery_decision_pin>{};
        return runtime::failure(path_error(errc::wrong_context));
    case local_object_state::deleting:
        return std::optional<recovery_decision_pin>{};
    }
    return runtime::failure(path_error(errc::wrong_context));
}

runtime::result<seastar::chunked_vector<std::uint32_t>>
order_recovery_catalog(std::span<const recovery_catalog_entry> catalog) {
    seastar::chunked_vector<std::uint32_t> order;
    order.reserve(catalog.size());
    for (std::size_t i = 0; i < catalog.size(); ++i)
        order.push_back(static_cast<std::uint32_t>(i));
    std::sort(
      order.begin(), order.end(), [&catalog](std::uint32_t a, std::uint32_t b) {
          return catalog[a].descriptor.segment.canonical_less(
            catalog[b].descriptor.segment);
      });
    // Two entries of one segment lie side by side.
    if (!segments_distinct(
          order, [&catalog](std::uint32_t index) -> const segment_context& {
              return catalog[index].descriptor.segment;
          }))
        return runtime::failure(path_error(errc::invalid_argument));
    return order;
}
} // namespace detail

} // namespace kwaque::storage
