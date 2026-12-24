#include "src/admin/admin_limits.h"
#include "src/admin/admin_server.h"
#include "src/admin/admin_server_test_support.h"
#include "src/base/metric_schema.h"
#include "src/base/units.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/net/api.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/later.hh>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <deque>
#include <exception>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {
using kwaque::literals::operator""_KiB;

#if !defined(SEASTAR_DEFAULT_ALLOCATOR)

class shard_pressure final {
public:
    seastar::future<> fill() {
        constexpr std::size_t chunk_size = 64_KiB;
        while (seastar::memory::stats().free_memory()
               > kwaque::admin::admin_reservation_bytes) {
            seastar::temporary_buffer<char> chunk{chunk_size};
            std::fill_n(chunk.get_write(), chunk.size(), 'x');
            ballast_.push_back(std::move(chunk));
            co_await seastar::maybe_yield();
        }
        const auto stats = seastar::memory::stats();
        failures_ = stats.failed_allocations();
        fallbacks_ = stats.fallback_allocations();
    }

    // What the metric budgets let a broker shard register beside the `admin`
    // families the server registers itself, each at its longest: its
    // components' memory, not the admin's, so before the ballast.
    void register_families(kwaque::admin::detail::registered_metrics admin) {
        kwaque::admin::detail::register_metric_budgets(families_, admin);
    }

    // A snapshot of them under the server's own bounds, twice: the second
    // verifies the first's release and the cache's reuse.
    seastar::future<> snapshot() {
        namespace metrics = seastar::metrics;
        const auto registered = kwaque::admin::detail::metrics_registered();
        if (
          registered.families != kwaque::metric_shard_families_cap
          || registered.series != kwaque::metric_shard_series_cap) {
            throw std::runtime_error(
              "the shard did not register what its budgets allow");
        }
        for (int round = 0; round != 2; ++round) {
            auto taken = metrics::impl::get_values(
              metrics::impl::default_handle(),
              kwaque::admin::detail::snapshot_limits());
            least_free_ = std::min(
              least_free_, seastar::memory::stats().free_memory());
            co_await taken.destroy();
        }
        std::printf(
          "admin memory: %zu families, %zu series, a snapshot left %llu of "
          "%llu bytes free\n",
          registered.families,
          registered.series,
          static_cast<unsigned long long>(least_free_),
          static_cast<unsigned long long>(
            kwaque::admin::admin_reservation_bytes));
        verify();
    }

    void verify() const {
        const auto stats = seastar::memory::stats();
        if (
          stats.failed_allocations() != failures_
          || stats.fallback_allocations() != fallbacks_) {
            throw std::runtime_error(
              "admin exceeded its native memory reservation");
        }
    }

    seastar::future<> stop() {
        families_.clear();
        ballast_.clear();
        return seastar::make_ready_future<>();
    }

private:
    std::deque<seastar::temporary_buffer<char>> ballast_;
    seastar::metrics::metric_groups families_;
    std::uint64_t least_free_{std::numeric_limits<std::uint64_t>::max()};
    std::uint64_t failures_{0};
    std::uint64_t fallbacks_{0};
};

class connection final {
public:
    explicit connection(seastar::socket_address address)
      : socket_(seastar::connect(address).get())
      , input_(socket_.input())
      , output_(socket_.output()) {}

    ~connection() {
        socket_.shutdown_input();
        socket_.shutdown_output();
        try {
            input_.close().get();
        } catch (...) {
        }
        try {
            output_.close().get();
        } catch (...) {
        }
    }

    void send(std::string_view request) {
        output_.write(request.data(), request.size()).get();
        output_.flush().get();
    }

    bool complete_response(bool chunked) {
        std::string prefix;
        std::string tail;
        try {
            while (true) {
                auto buffer = input_.read().get();
                if (buffer.empty()) {
                    break;
                }
                const auto amount = std::min(
                  std::size_t{256} - prefix.size(), buffer.size());
                prefix.append(buffer.get(), amount);
                const auto ending = std::min(std::size_t{16}, buffer.size());
                tail.append(buffer.get() + buffer.size() - ending, ending);
                if (tail.size() > 16) {
                    tail.erase(0, tail.size() - 16);
                }
            }
        } catch (const std::system_error&) {
            return false;
        }
        return prefix.starts_with("HTTP/1.1 200 ")
               && (!chunked || tail.ends_with("0\r\n\r\n"));
    }

private:
    seastar::connected_socket socket_;
    seastar::input_stream<char> input_;
    seastar::output_stream<char> output_;
};

void check_live(seastar::socket_address address) {
    connection live{address};
    live.send("GET /v1/health/live HTTP/1.1\r\n\r\n");
    if (!live.complete_response(false)) {
        throw std::runtime_error(
          "admin liveness failed under native memory pressure");
    }
}

void exercise(seastar::socket_address address) {
    check_live(address);
    {
        connection scrape{address};
        scrape.send("GET /metrics?__aggregate__=false HTTP/1.1\r\n\r\n");
        if (!scrape.complete_response(true)) {
            throw std::runtime_error(
              "admin scrape failed under native memory pressure");
        }
    }
    {
        std::vector<std::unique_ptr<connection>> scrapes;
        for (std::size_t i = 0; i < kwaque::admin::connections_per_shard
                                      * seastar::this_smp_shard_count();
             ++i) {
            try {
                auto scrape = std::make_unique<connection>(address);
                scrape->send(
                  "GET /metrics?__aggregate__=false HTTP/1.1\r\n\r\n");
                scrapes.push_back(std::move(scrape));
            } catch (const std::system_error&) {
                continue;
            }
        }
        std::size_t completed = 0;
        for (auto& scrape : scrapes) {
            completed += scrape->complete_response(true);
        }
        if (!completed) {
            throw std::runtime_error("all admitted concurrent scrapes failed");
        }
    }
    check_live(address);
}

#endif

TEST(AdminMemoryTest, NativeReservationContainsStartupScrapesAndShutdown) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    GTEST_SKIP()
      << "Native allocator pressure requires native allocator statistics";
#else
    // Run alone in a fresh process. Ballast is retained on every source shard,
    // so transient extra page consumption cannot escape through sampling gaps.
    const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
    seastar::sharded<shard_pressure> pressure;
    pressure.start().get();
    kwaque::admin::detail::restore_deadlines deadlines{256};
    kwaque::admin::admin_server server;
    std::exception_ptr failure;
    try {
        // What the server registers itself, counted on one that is stopped
        // again before anything is filled.
        std::vector<kwaque::admin::detail::registered_metrics> own;
        {
            kwaque::admin::admin_server counted;
            counted
              .start(
                endpoint.address,
                endpoint.port,
                seastar::this_smp_shard_count(),
                kwaque::admin::detail::restores_on(deadlines))
              .get();
            own = pressure
                    .map([](shard_pressure&) {
                        return kwaque::admin::detail::metrics_registered();
                    })
                    .get();
            counted.begin_shutdown().get();
            counted.stop().get();
        }
        pressure
          .invoke_on_all([&own](shard_pressure& shard) {
              shard.register_families(own[seastar::this_shard_id()]);
          })
          .get();
        pressure.invoke_on_all(&shard_pressure::fill).get();
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            kwaque::admin::detail::restores_on(deadlines))
          .get();
        pressure.invoke_on_all(&shard_pressure::snapshot).get();
        exercise(endpoint.socket());
        // Leave partial headers parked while the actual admin owner drains its
        // listener, cross-shard state, and scheduling group under the same cap.
        std::vector<std::unique_ptr<connection>> idle;
        const auto address = endpoint.socket();
        for (std::size_t i = 0; i < kwaque::admin::connections_per_shard
                                      * seastar::this_smp_shard_count();
             ++i) {
            try {
                auto pending = std::make_unique<connection>(address);
                pending->send("GET /metrics HTTP/1.1\r\nHeader: ");
                idle.push_back(std::move(pending));
            } catch (const std::system_error&) {
            }
        }
        server.begin_shutdown().get();
        server.stop().get();
    } catch (...) {
        failure = std::current_exception();
    }
    try {
        server.stop().get();
    } catch (...) {
        if (!failure) {
            failure = std::current_exception();
        }
    }
    try {
        pressure.invoke_on_all(&shard_pressure::verify).get();
    } catch (...) {
        if (!failure) {
            failure = std::current_exception();
        }
    }
    pressure.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
#endif
}

} // namespace
