#include "src/storage/recovery_inventory.h"

#include "src/storage/workload_budget.h"

#include <algorithm>
#include <new>

namespace kwaque::storage {

std::optional<recovery_store_verdict>
recovery_failure_verdict(errc code) noexcept {
    switch (code) {
    case errc::unsupported_format:
        return recovery_store_verdict::unsupported;
    case errc::malformed_data:
    case errc::corrupt_data:
    case errc::wrong_context:
    case errc::truncated_data:
    case errc::is_a_directory:
    case errc::not_a_directory:
        return recovery_store_verdict::corrupt;
    case errc::not_found:
        return recovery_store_verdict::lost;
    case errc::io_failure:
    case errc::unavailable:
    case errc::permission_denied:
    case errc::timed_out:
    case errc::fault_injected:
        return recovery_store_verdict::unavailable;
    default:
        return std::nullopt;
    }
}

recovery_store_verdict
recovery_state_verdict(local_store_state state) noexcept {
    switch (state) {
    case local_store_state::existing:
        return recovery_store_verdict::ready;
    case local_store_state::pristine:
        return recovery_store_verdict::lost;
    case local_store_state::incomplete:
        return recovery_store_verdict::incomplete;
    case local_store_state::unsupported:
        return recovery_store_verdict::unsupported;
    case local_store_state::corrupt:
        return recovery_store_verdict::corrupt;
    }
    return recovery_store_verdict::corrupt;
}

bool recovery_decision_retired(
  const recovery_decision_record& found,
  table_view<recovery_entry> entries,
  table_view<local_checkpoint_entry> durable) noexcept {
    const auto& value = found.value;
    const bool discard = value.action == local_recovery_action::discard;
    if (discard)
        for (const auto& entry : durable)
            if (
              entry.disposition
                == local_checkpoint_disposition::authorized_discard
              && entry.locator == found.pin.sequence.value())
                return false;
    const auto listed = std::find_if(
      entries.begin(), entries.end(), [&value](const recovery_entry& entry) {
          return entry.history.segment == value.segment;
      });
    if (listed == entries.end()) return true;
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

runtime::result<recovery_catalog_order> order_recovery_catalog(
  std::span<const recovery_catalog_entry> catalog, workload_budget& budget) {
    recovery_catalog_order output;
    if (catalog.empty()) return output;
    const auto charge = chunked_allocation_charge(
      budget, catalog.size(), sizeof(std::uint32_t));
    if (!charge) return runtime::failure(charge.error());
    auto held = budget.try_reserve(*charge);
    if (!held) return runtime::failure(held.error());
    output.held.emplace(std::move(*held));
    try {
        output.order.reserve(catalog.size());
        for (std::size_t i = 0; i < catalog.size(); ++i)
            output.order.push_back(static_cast<std::uint32_t>(i));
    } catch (const std::bad_alloc&) {
        return runtime::failure(path_error(errc::resource_exhausted));
    }
    std::sort(
      output.order.begin(),
      output.order.end(),
      [&catalog](std::uint32_t a, std::uint32_t b) {
          return catalog[a].descriptor.segment.canonical_less(
            catalog[b].descriptor.segment);
      });
    return output;
}

std::optional<std::uint32_t> recovery_catalog_order::find(
  std::span<const recovery_catalog_entry> catalog,
  const segment_context& segment) const noexcept {
    const auto at = std::lower_bound(
      order.begin(),
      order.end(),
      segment,
      [&catalog](std::uint32_t index, const segment_context& value) {
          return catalog[index].descriptor.segment.canonical_less(value);
      });
    if (at == order.end() || catalog[*at].descriptor.segment != segment)
        return std::nullopt;
    return *at;
}
} // namespace detail

} // namespace kwaque::storage
