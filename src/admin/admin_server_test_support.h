#pragma once

#include "src/admin/admin_limits.h"
#include "src/admin/admin_server.h"
#include "src/admin/admin_state.h"
#include "src/base/build_info.h"
#include "src/base/metric_schema.h"
#include "src/base/readiness.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/time.h"

#include <seastar/core/metrics.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/sstring.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/net/socket_defs.hh>

#include <sys/socket.h>
#include <sys/un.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <unistd.h>
#include <vector>

namespace kwaque::admin::detail {

// The time a test's readiness deadlines read, which the test moves, and an
// alarm it rings as that time passes.
inline runtime::monotonic_time restore_now{1'000'000'000};
struct restore_clock final {
    [[nodiscard]] static runtime::monotonic_time now() noexcept {
        return restore_now;
    }
};
using restore_deadlines
  = runtime::basic_deadlines<runtime::testing::hand_alarm, restore_clock>;

// The broker's restore delay, ended on `deadlines`.
inline readiness_restores restores_on(restore_deadlines& deadlines) {
    return {
      .deadlines = runtime::deadlines_handle{deadlines},
      .delay = runtime::duration_of(readiness_restore_delay)};
}

struct admin_server_test_access final {
    static seastar::httpd::http_server_control&
    native_server(admin_server& server) {
        return server.native_server_for_testing();
    }
    static seastar::future<std::vector<std::pair<bool, readiness_reasons>>>
    readiness_by_shard(admin_server& server) {
        return server.readiness_by_shard_for_testing();
    }
};

// The bounds the server scrapes a shard's snapshot under.
inline seastar::metrics::impl::snapshot_limits snapshot_limits() {
    seastar::metrics::impl::snapshot_limits limits;
    limits.families = metrics_snapshot_families;
    limits.series = metrics_snapshot_series;
    limits.metadata_bytes = metrics_snapshot_metadata_bytes;
    limits.value_bytes = metrics_snapshot_bytes;
    return limits;
}

// The families and series registered on this shard.
struct registered_metrics final {
    std::size_t families{0}, series{0};
};
inline registered_metrics
metrics_registered(int handle = seastar::metrics::default_handle()) {
    registered_metrics found;
    for (const auto& [name, family] :
         seastar::metrics::impl::get_value_map(handle)) {
        ++found.families;
        found.series += family.size();
    }
    return found;
}

// Registers what the metric budgets still let a broker shard register beside
// `held`, each family at its longest: a 64-character group and name, 160
// characters of help, the shard aggregated and, on each of its series, a
// device label.
inline void register_metric_budgets(
  seastar::metrics::metric_groups& group, registered_metrics held = {}) {
    namespace metrics = seastar::metrics;
    const seastar::sstring help(160, 'h');
    const seastar::sstring name(64, 'n');
    const metrics::label device{"device"};
    const auto families = metric_shard_families_cap - held.families;
    auto series = metric_shard_series_cap - held.series;
    for (std::size_t family = 0; family != families; ++family) {
        const auto left = families - family;
        const auto each = (series + left - 1) / left;
        series -= each;
        std::vector<metrics::metric_definition> definitions;
        for (std::size_t index = 0; index != each; ++index)
            definitions.push_back(
              metrics::make_gauge(
                name,
                [] { return 1; },
                metrics::description(help),
                {device(seastar::to_sstring(index))})
                .aggregate({metrics::shard_label}));
        const auto prefix = seastar::to_sstring(family);
        group.add_group(
          seastar::sstring(64 - prefix.size(), 'g') + prefix, definitions);
    }
}

// Registers the I/O queue's share of the budgets as the broker keeps it, at
// its most: on every queue and scheduling group a series of each kept
// per-class family, and on every queue one of the per-queue family, with the
// labels Seastar gives them at their longest and the mount point's at its
// bound.
inline void register_io_queue_share(seastar::metrics::metric_groups& group) {
    namespace metrics = seastar::metrics;
    static_assert(metric_io_queue_kept.size() == 3);
    const metrics::label mountpoint{"mountpoint"};
    const metrics::label scheduling_class{"class"};
    const metrics::label io_group{"iogroup"};
    const auto shard = metrics::shard_label("1023");
    std::vector<metrics::metric_definition> definitions;
    for (std::size_t queue = 0; queue != metric_io_queues; ++queue) {
        const auto name = seastar::to_sstring(queue);
        const auto mounted = mountpoint(
          seastar::sstring(metric_io_queue_mountpoint_bytes - name.size(), 'm')
          + name);
        for (std::size_t index = 0; index != metric_io_queue_groups; ++index) {
            const auto suffix = seastar::to_sstring(index);
            const auto in_class = scheduling_class(
              seastar::sstring(39 - suffix.size(), 'c') + suffix);
            for (const auto* family : {"total_bytes", "total_operations"})
                definitions.push_back(
                  metrics::make_counter(
                    family,
                    [] { return 1; },
                    metrics::description("Total passed in the queue"),
                    {shard, mounted, in_class, io_group("1023")}));
        }
        definitions.push_back(
          metrics::make_gauge(
            "flow_ratio",
            [] { return 1.0; },
            metrics::description("Ratio of dispatch rate to completion rate"),
            {shard, mounted, io_group("1023")}));
    }
    group.add_group("io_queue", definitions);
}

// Registers the build information's one series as the admin does, with its
// labels and help at their longest.
inline void
register_build_info_at_bounds(seastar::metrics::metric_groups& group) {
    namespace metrics = seastar::metrics;
    group.add_group(
      "build",
      {metrics::make_gauge(
         "info",
         [] { return 1U; },
         metrics::description(seastar::sstring(160, 'h')),
         {metrics::label("version")(
            std::string(build_info::maximum_version_bytes, 'v')),
          metrics::label("revision")(
            std::string(build_info::maximum_git_revision_bytes, 'r')),
          metrics::label("build_mode")(
            std::string(build_info::maximum_build_mode_bytes, 'm')),
          metrics::label("dirty")(
            std::string(build_info::maximum_git_dirty_bytes, 'd')),
          metrics::shard_label("1023")})
         .aggregate({metrics::shard_label})});
}

struct leased_endpoint final {
    std::string address;
    std::uint16_t port;

    [[nodiscard]] seastar::socket_address socket() const {
        return seastar::socket_address{
          seastar::net::inet_address{address}, port};
    }
};

// Returns a loopback address that no concurrent test process uses, so a
// server never binds a port a probe released. The lease is an abstract Unix
// socket named after the address, shared with the Python smoke harness.
inline leased_endpoint lease_loopback_endpoint(std::uint16_t port = 9644) {
    static std::vector<int> leases;
    constexpr unsigned octets = 254U * 256U * 254U;
    const auto start = static_cast<unsigned>(::getpid()) * 7919U;
    for (unsigned attempt = 0; attempt < 4096U; ++attempt) {
        const unsigned index = (start + attempt) % octets;
        const std::string address
          = "127." + std::to_string(1U + index % 254U) + "."
            + std::to_string((index / 254U) % 256U) + "."
            + std::to_string(1U + (index / (254U * 256U)) % 254U);
        const std::string name = "kwaque-test-endpoint-" + address;
        sockaddr_un lease{};
        lease.sun_family = AF_UNIX;
        if (name.size() + 1U > sizeof(lease.sun_path)) {
            throw std::length_error("lease name exceeds the socket path");
        }
        std::memcpy(lease.sun_path + 1, name.data(), name.size());
        const int descriptor = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (descriptor < 0) {
            throw std::runtime_error("cannot create an endpoint lease");
        }
        const auto length = static_cast<socklen_t>(
          offsetof(sockaddr_un, sun_path) + 1U + name.size());
        if (
          ::bind(descriptor, reinterpret_cast<const sockaddr*>(&lease), length)
          == 0) {
            leases.push_back(descriptor);
            return {address, port};
        }
        ::close(descriptor);
    }
    throw std::runtime_error("unable to lease a loopback endpoint");
}

} // namespace kwaque::admin::detail
