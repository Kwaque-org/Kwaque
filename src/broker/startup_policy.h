#pragma once

#include "src/config/bootstrap_config.h"
#include "src/resource/resource_config.h"

#include <seastar/core/app-template.hh>

#include <boost/program_options/variables_map.hpp>

#include <array>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

namespace kwaque::broker::detail {

// A configuration or runtime-option problem; retrying without changing the
// configuration fails the same way.
class configuration_error final : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

struct configuration_identity final {
    std::array<char, 64> checksum{};
    std::uint64_t bytes{0};

    [[nodiscard]] std::string_view checksum_view() const noexcept {
        return {checksum.data(), checksum.size()};
    }

    bool operator==(const configuration_identity&) const = default;
};

[[nodiscard]] configuration_identity
identify_configuration(std::string_view contents);

void configure_allocation_failure_policy(
  seastar::app_template::seastar_options& options);
void validate_broker_profile(const config::bootstrap_config& configuration);

// Refuses a reactor backend that leaves its writes behind: a process that ends
// waits for what it gave to linux-aio, and not for what it gave to an io_uring,
// which its device may still end once the next process has written there. A
// developer's broker is only told, by what this returns.
[[nodiscard]] std::string
validate_reactor_backend(std::string_view backend, bool developer_mode);

// Whether the command line gave the option `name`; a switch, whether it is on.
[[nodiscard]] bool given(
  const boost::program_options::variables_map& options, std::string_view name);
void validate_runtime_configuration(
  boost::program_options::variables_map& options);

[[nodiscard]] bool admin_is_loopback(std::string_view address);

// `storage` is what the storage engine's configuration takes from the
// loaded one, rendered after the rest.
[[nodiscard]] std::string render_startup_policy(
  const seastar::app_template::seastar_options& runtime,
  const config::bootstrap_config& configuration,
  const configuration_identity& identity,
  const resource::resource_config& resources,
  unsigned actual_shards,
  std::string_view actual_backend,
  std::span<const config::config_value> storage);

} // namespace kwaque::broker::detail
