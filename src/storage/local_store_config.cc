#include "src/storage/local_store_config.h"

#include "src/base/error.h"
#include "src/base/units.h"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <string_view>

namespace kwaque::storage {
local_root_entry local_root_entry_of(std::string_view name) noexcept {
    if (name == "store.meta") return local_root_entry::identity;
    if (name.starts_with("store.meta.tmp-"))
        return local_root_entry::identity_temporary;
    if (name == "shards") return local_root_entry::shards;
    if (name == local_pid_file_name || name == local_deployment_probe_name)
        return local_root_entry::broker_file;
    if (name == local_lost_and_found_name)
        return local_root_entry::broker_entry;
    return local_root_entry::none;
}
local_root_entry local_root_entry_of(
  const local_device_spec& spec, std::string_view name) noexcept {
    if (
      const auto known = local_root_entry_of(name);
      known != local_root_entry::none)
        return known;
    if (spec.mount_marker && name == spec.mount_marker->value())
        return local_root_entry::broker_file;
    const bool named = std::any_of(
      spec.broker_entries.begin(),
      spec.broker_entries.end(),
      [name](const runtime::file_name& entry) {
          return entry.value() == name;
      });
    return named ? local_root_entry::broker_entry : local_root_entry::none;
}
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

runtime::result<void>
validate_local_device_spec(const local_device_spec& spec) {
    if (auto path = validate_local_path(spec.root); !path) return path;
    if (!spec.owner.store_wide() || !spec.identity.shard_count)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    if (spec.identity.shard_count > maximum_local_shards)
        return runtime::failure(detail::path_error(errc::resource_exhausted));
    if (spec.identity.layout_version!=1
        || (spec.identity.role!=local_device_role::data && spec.identity.role!=local_device_role::wal_control && spec.identity.role!=local_device_role::all))
        return runtime::failure(detail::path_error(errc::unsupported_format));
    // A name the root gives the store or the broker cannot also be the
    // marker or another broker entry.
    const auto reserved = [](std::string_view name) {
        return local_root_entry_of(name) != local_root_entry::none;
    };
    if (spec.mount_marker && reserved(spec.mount_marker->value()))
        return runtime::failure(detail::path_error(errc::invalid_argument));
    if (spec.broker_entries.size() > maximum_broker_entries)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    for (std::size_t i = 0; i < spec.broker_entries.size(); ++i) {
        const auto& name = spec.broker_entries[i].value();
        if (
          reserved(name)
          || (spec.mount_marker && name == spec.mount_marker->value()))
            return runtime::failure(detail::path_error(errc::invalid_argument));
        for (std::size_t j = 0; j < i; ++j)
            if (spec.broker_entries[j].value() == name)
                return runtime::failure(
                  detail::path_error(errc::invalid_argument));
    }
    const auto paths = local_paths::make(spec.root).value();
    for (const auto& selected :
         {paths.store(), paths.control(spec.identity.shard_count - 1)}) {
        if (!selected) return runtime::failure(selected.error());
        const auto split = selected->value().rfind('/');
        auto parent = runtime::file_path::make(
          split == 0 ? "/" : selected->value().substr(0, split));
        auto name = runtime::file_name::make(
          selected->value().substr(split + 1));
        if (!parent || !name)
            return runtime::failure(detail::path_error(errc::invalid_argument));
        auto temp = local_temporary_name(
          *name, local_publication_generation::make(1).value(), 63);
        if (!temp) return runtime::failure(temp.error());
        auto full = local_child_path(*parent, *temp);
        if (!full) return runtime::failure(full.error());
    }
    return {};
}
runtime::result<void>
validate_local_device_set(std::span<const local_device_spec> specs) {
    if (specs.empty() || specs.size() > maximum_local_devices)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    std::size_t controls = 0;
    for (std::size_t i = 0; i < specs.size(); ++i) {
        const auto& spec = specs[i];
        if (auto valid = validate_local_device_spec(spec); !valid) return valid;
        if (
          spec.owner.cluster() != specs[0].owner.cluster()
          || spec.owner.broker() != specs[0].owner.broker()
          || spec.identity.shard_count != specs[0].identity.shard_count)
            return runtime::failure(detail::path_error(errc::wrong_context));
        controls += spec.controls() ? 1U : 0U;
        for (std::size_t j = 0; j < i; ++j) {
            if (
              spec.owner.device() == specs[j].owner.device()
              || spec.directory == specs[j].directory
              || runtime::path_covers(spec.root.value(), specs[j].root.value())
              || runtime::path_covers(specs[j].root.value(), spec.root.value()))
                return runtime::failure(
                  detail::path_error(errc::wrong_context));
        }
    }
    if (controls != 1)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return {};
}
runtime::result<void> local_store_io_limits::validate() const noexcept {
    if (
      !charge || operation_bytes.value() == 0 || operation_bytes.value() > 4_MiB
      || metadata_bytes.value() == 0 || metadata_bytes > operation_bytes
      || execution_bytes.value() == 0
      || execution_bytes.value() > maximum_contiguous_allocation_bytes)
        return runtime::failure(detail::path_error(errc::invalid_argument));
    return {};
}
} // namespace kwaque::storage
