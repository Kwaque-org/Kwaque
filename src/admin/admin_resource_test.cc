#include "src/admin/admin_limits.h"
#include "src/admin/admin_server.h"
#include "src/admin/admin_server_test_support.h"
#include "src/base/metric_schema.h"
#include "src/base/readiness.h"
#include "src/base/units.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/testing/contracts/hand_alarm.h"
#include "src/runtime/time.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/iostream.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/metrics_api.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/preempt.hh>
#include <seastar/core/prometheus.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/seastar.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sleep.hh>
#include <seastar/core/smp.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/http/function_handlers.hh>
#include <seastar/http/httpd.hh>
#include <seastar/net/api.hh>
#include <seastar/net/inet_address.hh>
#include <seastar/util/later.hh>

#include <gtest/gtest.h>
#include <sys/socket.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

struct prometheus_test_fixture {
    static seastar::future<> write(
      seastar::prometheus::config config,
      seastar::prometheus::details::write_body_args args,
      seastar::output_stream<char> output) {
        return seastar::prometheus::details::test_access{}.write_body(
          std::move(config), std::move(args), std::move(output));
    }
};

namespace {
using kwaque::admin::detail::restore_deadlines;
using kwaque::admin::detail::restore_now;
using kwaque::admin::detail::restores_on;
using kwaque::literals::operator""_KiB;
using kwaque::literals::operator""_MiB;

using namespace std::chrono_literals;
namespace http = seastar::http;
namespace httpd = seastar::httpd;
namespace metrics = seastar::metrics;

class client final {
public:
    explicit client(seastar::socket_address address)
      : socket(seastar::connect(address).get())
      , input(socket.input())
      , output(socket.output()) {}

    ~client() {
        socket.shutdown_input();
        socket.shutdown_output();
        try {
            input.close().get();
        } catch (...) {
        }
        try {
            output.close().get();
        } catch (...) {
        }
    }

    void send(std::string_view bytes) {
        output.write(bytes.data(), bytes.size()).get();
        output.flush().get();
    }

    std::string response() {
        std::string result;
        while (true) {
            seastar::temporary_buffer<char> next;
            try {
                next = input.read().get();
            } catch (const std::system_error&) {
                if (!result.empty()) {
                    return result;
                }
                throw;
            }
            if (next.empty()) {
                return result;
            }
            if (result.size() + next.size() > 64_KiB) {
                throw std::length_error(
                  "test response exceeded expected bound");
            }
            result.append(next.get(), next.size());
        }
    }

    seastar::connected_socket socket;
    seastar::input_stream<char> input;
    seastar::output_stream<char> output;
};

class server_fixture final {
public:
    explicit server_fixture(httpd::request_limits limits = {}) {
        server.set_request_limits(limits);
        auto handler = std::make_unique<httpd::function_handler>(
          [this](httpd::const_req, http::reply&) {
              ++handled;
              return seastar::sstring{"ready"};
          },
          "txt");
        server._routes.put(httpd::GET, "/", handler.get());
        static_cast<void>(handler.release());
        seastar::listen_options options;
        options.reuse_address = true;
        options.set_fixed_cpu(seastar::this_shard_id());
        server
          .listen(
            seastar::socket_address{seastar::net::inet_address{"127.0.0.1"}, 0},
            options)
          .get();
        address = httpd::http_server_tester::listeners(server)
                    .front()
                    .local_address();
    }

    ~server_fixture() { stop(); }

    void stop() {
        if (!stopped) {
            server.stop().get();
            stopped = true;
        }
    }

    httpd::http_server server{"admin-resource-test"};
    seastar::socket_address address;
    unsigned handled{0};
    bool stopped{false};
};

void wait_for_connections(httpd::http_server& server, std::uint64_t count) {
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (server.current_connections() != count
           && std::chrono::steady_clock::now() < deadline) {
        seastar::sleep(1ms).get();
    }
    ASSERT_EQ(server.current_connections(), count);
}

std::size_t admin_group_metrics() {
    std::size_t count = 0;
    for (const auto& [name, family] : metrics::impl::get_value_map()) {
        for (const auto& [labels, metric] : family) {
            const auto group = labels.labels().find("group");
            if (
              group != labels.labels().end()
              && group->second.value() == "admin") {
                ++count;
            }
        }
    }
    return count;
}

httpd::request_limits short_deadlines() {
    httpd::request_limits limits;
    limits.header_timeout = 100ms;
    limits.exchange_timeout = 250ms;
    return limits;
}

seastar::future<> write_until_disconnected(
  seastar::output_stream<char> output, std::size_t& written) {
    const std::array<char, 8192> chunk{};
    std::exception_ptr failure;
    try {
        for (std::size_t index = 0; index < 8192; ++index) {
            co_await output.write(chunk.data(), chunk.size());
            written += chunk.size();
        }
    } catch (...) {
        failure = std::current_exception();
    }
    try {
        co_await output.close();
    } catch (...) {
        if (!failure) {
            failure = std::current_exception();
        }
    }
    if (failure) {
        std::rethrow_exception(failure);
    }
}

TEST(
  AdminResourceTest,
  RejectsOversizedLineHeadersAndRepeatedFieldsBeforeRouting) {
    server_fixture fixture;
    const std::array requests{
      "GET /" + std::string(kwaque::admin::request_line_bytes, 'x')
        + " HTTP/1.1\r\n\r\n",
      "GET / HTTP/1.1\r\nHeader: "
        + std::string(kwaque::admin::header_bytes, 'x') + "\r\n\r\n",
      [] {
          std::string request = "GET / HTTP/1.1\r\n";
          for (std::size_t i = 0; i <= kwaque::admin::header_count; ++i) {
              request += "Repeated: x\r\n";
          }
          return request + "\r\n";
      }(),
    };
    for (const auto& request : requests) {
        client connection(fixture.address);
        connection.send(request);
        EXPECT_NE(
          connection.response().find("400 Bad Request"), std::string::npos);
    }
    EXPECT_EQ(fixture.handled, 0U);
}

TEST(AdminResourceTest, RejectsBodyDeclarationsWithoutWaitingForTheirBodies) {
    server_fixture fixture;
    const std::array headers{
      "Content-Length: 1\r\n",
      "Content-Length: 0\r\nContent-Length: 0\r\n",
      "Content-Length: invalid\r\n",
      "Transfer-Encoding: chunked\r\n",
      "Transfer-Encoding: \r\n",
      "Content-Length: 99\r\nExpect: 100-continue\r\n",
    };
    for (const auto* header : headers) {
        client connection(fixture.address);
        connection.send("GET / HTTP/1.1\r\n" + std::string(header) + "\r\n");
        const auto response = connection.response();
        EXPECT_NE(response.find("413 Payload Too Large"), std::string::npos);
        EXPECT_EQ(response.find("100 Continue"), std::string::npos);
    }
    EXPECT_EQ(fixture.handled, 0U);
    for (const auto* length : {"0", "0000", " \t0000 \t"}) {
        client allowed(fixture.address);
        allowed.send(
          "GET / HTTP/1.1\r\nContent-Length: " + std::string(length)
          + "\r\n\r\n");
        EXPECT_NE(allowed.response().find("200 OK"), std::string::npos);
    }
    EXPECT_EQ(fixture.handled, 3U);
}

TEST(
  AdminResourceTest,
  ConnectionCapacityPrecedesProtocolConstructionAndShutdownReleasesIt) {
    server_fixture fixture;
    std::vector<std::unique_ptr<client>> connections;
    for (std::size_t index = 0; index < kwaque::admin::connections_per_shard;
         ++index) {
        connections.push_back(std::make_unique<client>(fixture.address));
    }
    wait_for_connections(fixture.server, kwaque::admin::connections_per_shard);
    const auto admitted = fixture.server.total_connections();
    try {
        client rejected(fixture.address);
        EXPECT_TRUE(rejected.response().empty());
    } catch (const std::system_error&) {
        // A reset or EOF both close an excess socket before protocol dispatch.
    }
    EXPECT_EQ(fixture.server.total_connections(), admitted);
    EXPECT_EQ(
      fixture.server.current_connections(),
      kwaque::admin::connections_per_shard);
    fixture.stop();
    EXPECT_EQ(fixture.server.current_connections(), 0U);
}

TEST(AdminResourceTest, TrickleCannotRenewAbsoluteHeaderLifetime) {
    server_fixture fixture(short_deadlines());
    client connection(fixture.address);
    connection.send("GET / HTTP/1.1\r\nHeader: ");
    const auto started = std::chrono::steady_clock::now();
    unsigned ticks = 0;
    while (std::chrono::steady_clock::now() - started < 400ms) {
        try {
            connection.send("x");
        } catch (const std::system_error&) {
        }
        ++ticks;
        seastar::sleep(20ms).get();
        if (fixture.server.current_connections() == 0) {
            break;
        }
    }
    EXPECT_GE(ticks, 2U);
    EXPECT_LT(std::chrono::steady_clock::now() - started, 400ms);
    EXPECT_EQ(fixture.server.current_connections(), 0U);
    EXPECT_EQ(fixture.handled, 0U);
}

TEST(
  AdminResourceTest,
  StalledResponseReaderLosesItsConnectionAndControlKeepsRunning) {
    std::size_t written = 0;
    server_fixture fixture(short_deadlines());
    auto handler = std::make_unique<httpd::function_handler>(
      [&written](httpd::const_req, http::reply& reply) {
          reply.write_body(
            "txt", [&written](seastar::output_stream<char>&& output) {
                return write_until_disconnected(std::move(output), written);
            });
          return seastar::sstring{};
      },
      "txt");
    fixture.server._routes.put(httpd::GET, "/large", handler.get());
    static_cast<void>(handler.release());
    client connection(fixture.address);
    const int receive_bytes = 1024;
    connection.socket.set_sockopt(
      SOL_SOCKET, SO_RCVBUF, &receive_bytes, sizeof(receive_bytes));
    connection.send("GET /large HTTP/1.1\r\n\r\n");
    wait_for_connections(fixture.server, 1);
    unsigned ticks = 0;
    const auto deadline = std::chrono::steady_clock::now() + 1s;
    while (fixture.server.current_connections()
           && std::chrono::steady_clock::now() < deadline) {
        seastar::sleep(10ms).get();
        ++ticks;
    }
    EXPECT_GT(ticks, 1U);
    EXPECT_GT(written, 0U);
    EXPECT_LT(written, 64_MiB);
    EXPECT_EQ(fixture.server.current_connections(), 0U);
}

TEST(AdminResourceTest, ShutdownDrainsAStalledOutputBeforeItsDeadline) {
    std::size_t written = 0;
    server_fixture fixture;
    auto handler = std::make_unique<httpd::function_handler>(
      [&written](httpd::const_req, http::reply& reply) {
          reply.write_body(
            "txt", [&written](seastar::output_stream<char>&& output) {
                return write_until_disconnected(std::move(output), written);
            });
          return seastar::sstring{};
      },
      "txt");
    fixture.server._routes.put(httpd::GET, "/large", handler.get());
    static_cast<void>(handler.release());
    client connection(fixture.address);
    const int receive_bytes = 1024;
    connection.socket.set_sockopt(
      SOL_SOCKET, SO_RCVBUF, &receive_bytes, sizeof(receive_bytes));
    connection.send("GET /large HTTP/1.1\r\n\r\n");
    wait_for_connections(fixture.server, 1);
    while (!written && fixture.server.current_connections()) {
        seastar::sleep(1ms).get();
    }
    EXPECT_GT(written, 0U);
    fixture.stop();
    EXPECT_EQ(fixture.server.current_connections(), 0U);
}

TEST(
  AdminResourceTest,
  SnapshotAdmissionAndPreflightFailuresReleaseSourceOwnership) {
    metrics::impl::snapshot_limits limits;
    auto first = metrics::impl::get_values(
      metrics::impl::default_handle(), limits);
    EXPECT_THROW(
      metrics::impl::get_values(metrics::impl::default_handle(), limits),
      std::runtime_error);
    first.destroy().get();
    limits.families = 0;
    EXPECT_THROW(
      metrics::impl::get_values(metrics::impl::default_handle(), limits),
      std::length_error);
    limits.families = 256;
    limits.value_bytes = 1;
    EXPECT_THROW(
      metrics::impl::get_values(metrics::impl::default_handle(), limits),
      std::length_error);
    limits.value_bytes = kwaque::admin::metrics_snapshot_bytes;
    auto again = metrics::impl::get_values(
      metrics::impl::default_handle(), limits);
    again.destroy().get();
}

TEST(
  AdminResourceTest,
  ConcurrentScrapesStayWithinReservationAndReleaseSourceQuota) {
    // What a broker shard may register at most, its components' own memory.
    metrics::metric_groups registered;
    kwaque::admin::detail::register_metric_budgets(
      registered, kwaque::admin::detail::metrics_registered());
    const auto before = seastar::memory::stats().free_memory();
    server_fixture fixture;
    seastar::prometheus::config config;
    config.snapshot_bounds = kwaque::admin::detail::snapshot_limits();
    seastar::prometheus::add_prometheus_routes(fixture.server, config).get();
    std::vector<std::unique_ptr<client>> clients;
    for (std::size_t index = 0; index < kwaque::admin::connections_per_shard;
         ++index) {
        clients.push_back(std::make_unique<client>(fixture.address));
        clients.back()->send(
          "GET /metrics?__aggregate__=false HTTP/1.1\r\n\r\n");
    }
    auto peak = before > seastar::memory::stats().free_memory()
                  ? before - seastar::memory::stats().free_memory()
                  : 0;
    for (auto& connection : clients) {
        // Competing scrapes queue for each source shard's snapshot slot.
        std::string head;
        std::string tail;
        while (true) {
            auto buffer = connection->input.read().get();
            if (buffer.empty()) {
                break;
            }
            if (head.size() < 16) {
                head.append(
                  buffer.get(), std::min(buffer.size(), 16 - head.size()));
            }
            tail.append(buffer.get(), buffer.size());
            if (tail.size() > 16) {
                tail.erase(0, tail.size() - 16);
            }
            const auto remaining = seastar::memory::stats().free_memory();
            if (remaining < before) {
                peak = std::max(peak, before - remaining);
            }
        }
        EXPECT_TRUE(head.starts_with("HTTP/1.1 200")) << head;
        EXPECT_TRUE(tail.ends_with("0\r\n\r\n")) << tail;
    }
    wait_for_connections(fixture.server, 0);
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    EXPECT_LT(peak, kwaque::admin::admin_reservation_bytes);
#endif
    std::cout << "admin saturation retained bytes=" << peak << '\n';
    auto snapshot = metrics::impl::get_values(
      metrics::impl::default_handle(), config.snapshot_bounds);
    snapshot.destroy().get();
}

TEST(AdminResourceTest, DisabledSeriesDoNotConsumeSnapshotCapacity) {
    // Every shard registers disabled queue series for each peer shard; on a
    // large host they would exceed the series cap if they were counted.
    constexpr int handle = 19;
    metrics::metric_groups group{handle};
    const metrics::label peer{"peer"};
    for (unsigned index = 0; index < 4096; ++index) {
        group.add_group(
          "disabled_probe",
          {metrics::make_gauge(
            "value", [] { return 1; }, metrics::description{}, {peer(index)})(
            metrics::metric_disabled)});
    }
    group.add_group(
      "enabled_probe", {metrics::make_gauge("value", [] { return 1; })});
    const metrics::impl::snapshot_limits limits;
    auto snapshot = metrics::impl::get_values(handle, limits);
    EXPECT_EQ(snapshot->values.size(), 1U);
    snapshot.destroy().get();

    for (unsigned index = 0; index < limits.series; ++index) {
        group.add_group(
          "enabled_bound",
          {metrics::make_gauge(
            "value", [] { return 1; }, metrics::description{}, {peer(index)})});
    }
    EXPECT_THROW(metrics::impl::get_values(handle, limits), std::length_error);
}

TEST(AdminResourceTest, QueuedSnapshotAdmissionWaitsForTheShardSlot) {
    const metrics::impl::snapshot_limits limits;
    auto held = metrics::impl::get_values(
      metrics::impl::default_handle(), limits);
    auto waiting = seastar::get_units(
      metrics::impl::snapshot_admission(), 1, std::chrono::seconds{5});
    seastar::yield().get();
    EXPECT_FALSE(waiting.available());
    held.destroy().get();
    auto admitted = metrics::impl::get_values(
      metrics::impl::default_handle(), limits, waiting.get());
    admitted.destroy().get();
    EXPECT_THROW(
      metrics::impl::get_values(
        metrics::impl::default_handle(), limits, seastar::semaphore_units<>{}),
      std::invalid_argument);
}

TEST(AdminResourceTest, HealthRoutesFollowTheLifecycleOverHttp) {
    const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
    restore_deadlines deadlines{256};
    kwaque::admin::admin_server server;
    const auto request = [&endpoint](std::string_view line) {
        client connection(endpoint.socket());
        connection.send(std::string{line} + " HTTP/1.1\r\n\r\n");
        return connection.response();
    };
    std::exception_ptr failure;
    try {
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            restores_on(deadlines))
          .get();
        EXPECT_NE(
          request("GET /v1/health/live").find("200 OK"), std::string::npos);
        const auto starting = request("GET /v1/health/ready");
        EXPECT_NE(starting.find("503 Service Unavailable"), std::string::npos);
        EXPECT_NE(starting.find("application/problem+json"), std::string::npos);

        server.mark_started(std::chrono::seconds{1}).get();
        EXPECT_NE(
          request("GET /v1/health/ready").find("200 OK"), std::string::npos);
        const auto head = request("HEAD /v1/health/ready");
        EXPECT_NE(head.find("200 OK"), std::string::npos);
        EXPECT_TRUE(head.ends_with("\r\n\r\n")) << head;
        EXPECT_NE(request("HEAD /metrics").find("200 OK"), std::string::npos);
        EXPECT_NE(
          request("GET /missing").find("404 Not Found"), std::string::npos);
        const auto method = request("POST /v1/health/live");
        EXPECT_NE(method.find("405 Method Not Allowed"), std::string::npos);
        EXPECT_NE(method.find("Allow: GET, HEAD"), std::string::npos);

        server.begin_shutdown().get();
        EXPECT_NE(
          request("GET /v1/health/live").find("200 OK"), std::string::npos);
        EXPECT_NE(
          request("GET /v1/health/ready").find("503 Service Unavailable"),
          std::string::npos);
    } catch (...) {
        failure = std::current_exception();
    }
    server.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

TEST(AdminResourceTest, ReadinessIsWithdrawnAndRestoredAcrossShards) {
    using kwaque::readiness_bit;
    using kwaque::readiness_reason;
    using kwaque::readiness_reasons;
    using access = kwaque::admin::detail::admin_server_test_access;
    ASSERT_EQ(seastar::this_smp_shard_count(), 2U);
    const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
    restore_deadlines deadlines{256};
    kwaque::admin::admin_server server;
    const auto request = [&endpoint](std::string_view line) {
        client connection(endpoint.socket());
        connection.send(std::string{line} + " HTTP/1.1\r\n\r\n");
        return connection.response();
    };
    // Statements and broadcasts are messages; wait until every shard has
    // heard the expected set.
    const auto settle = [&server](bool ready, readiness_reasons reasons) {
        for (int attempt = 0; attempt < 1'000; ++attempt) {
            const auto shards = access::readiness_by_shard(server).get();
            if (std::ranges::all_of(shards, [&](const auto& shard) {
                    return shard.first == ready && shard.second == reasons;
                })) {
                return true;
            }
            seastar::yield().get();
        }
        return false;
    };
    const auto space = readiness_bit(readiness_reason::no_space);
    const auto wal = readiness_bit(readiness_reason::wal_ceiling);
    // The observer is called until the server stops; its draining is a change.
    std::vector<std::pair<bool, readiness_reasons>> seen;
    std::exception_ptr failure;
    try {
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            // Restored at once, so each shard's release shows; the delay has
            // its own case.
            kwaque::admin::readiness_restores{
              .deadlines = kwaque::runtime::deadlines_handle{deadlines},
              .delay = {}})
          .get();
        server.observe_readiness(
          [&seen](bool ready, readiness_reasons reasons) {
              seen.emplace_back(ready, reasons);
          });
        const auto reporter = server.reporter();
        // Shard 1 holds a reason for device 1 before the start finishes; the
        // start's settled publication keeps its device.
        seastar::smp::submit_to(1, [reporter] {
            reporter(readiness_reason::no_space, true, 0b10);
        }).get();
        server.mark_started(std::chrono::seconds{1}).get();
        EXPECT_TRUE(settle(false, space));
        const auto withdrawn = request("GET /v1/health/ready");
        EXPECT_NE(withdrawn.find("503 Service Unavailable"), std::string::npos);
        EXPECT_NE(
          withdrawn.find(R"("reasons":["no_space"])"), std::string::npos);
        EXPECT_NE(
          withdrawn.find(R"("devices":{"no_space":[1]})"), std::string::npos);
        EXPECT_NE(
          request("GET /v1/health/live").find("200 OK"), std::string::npos);

        // Shard 0 holds another; shard 1's restore keeps it unready.
        reporter(readiness_reason::wal_ceiling, true, 0);
        EXPECT_TRUE(settle(false, static_cast<readiness_reasons>(wal | space)));
        seastar::smp::submit_to(1, [reporter] {
            reporter(readiness_reason::no_space, false, 0);
        }).get();
        EXPECT_TRUE(settle(false, wal));
        reporter(readiness_reason::wal_ceiling, false, 0);
        EXPECT_TRUE(settle(true, 0));
        EXPECT_NE(
          request("GET /v1/health/ready").find("200 OK"), std::string::npos);
        const std::vector<std::pair<bool, readiness_reasons>> expected{
          {false, space},
          {false, static_cast<readiness_reasons>(wal | space)},
          {false, wal},
          {true, 0},
        };
        EXPECT_EQ(seen, expected);
    } catch (...) {
        failure = std::current_exception();
    }
    server.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

// A reason released by the last shard keeps the endpoint at 503, naming it
// restoring and its devices, until 10 s after the release; then one restore.
TEST(AdminResourceTest, AReleasedReasonIsRestoredOnlyAfterItsDelay) {
    using access = kwaque::admin::detail::admin_server_test_access;
    using kwaque::readiness_bit;
    using kwaque::readiness_reason;
    using kwaque::readiness_reasons;
    const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
    restore_now = kwaque::runtime::monotonic_time{1'000'000'000};
    restore_deadlines deadlines{256};
    kwaque::admin::admin_server server;
    const auto request = [&endpoint](std::string_view line) {
        client connection(endpoint.socket());
        connection.send(std::string{line} + " HTTP/1.1\r\n\r\n");
        return connection.response();
    };
    const auto settle = [&server](bool ready, readiness_reasons reasons) {
        for (int attempt = 0; attempt < 1'000; ++attempt) {
            const auto shards = access::readiness_by_shard(server).get();
            if (std::ranges::all_of(shards, [&](const auto& shard) {
                    return shard.first == ready && shard.second == reasons;
                })) {
                return true;
            }
            seastar::yield().get();
        }
        return false;
    };
    const auto wal = readiness_bit(readiness_reason::wal_ceiling);
    std::vector<std::pair<bool, readiness_reasons>> seen;
    std::exception_ptr failure;
    try {
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            restores_on(deadlines))
          .get();
        server.observe_readiness(
          [&seen](bool ready, readiness_reasons reasons) {
              seen.emplace_back(ready, reasons);
          });
        server.mark_started(std::chrono::seconds{1}).get();
        const auto reporter = server.reporter();
        // Shard 1 holds the ceiling for device 2.
        seastar::smp::submit_to(1, [reporter] {
            reporter(readiness_reason::wal_ceiling, true, 0b100);
        }).get();
        EXPECT_TRUE(settle(false, wal));
        const auto held = request("GET /v1/health/ready");
        EXPECT_NE(held.find(R"("reasons":["wal_ceiling"])"), std::string::npos);
        EXPECT_NE(
          held.find(R"("devices":{"wal_ceiling":[2]})"), std::string::npos);
        EXPECT_EQ(held.find("restoring"), std::string::npos);
        seastar::smp::submit_to(1, [reporter] {
            reporter(readiness_reason::wal_ceiling, false, 0);
        }).get();
        // The release reaches every shard as restoring, still unready.
        for (int attempt = 0; attempt != 1'000; ++attempt) {
            if (
              request("GET /v1/health/ready")
                .find(R"("restoring":["wal_ceiling"])")
              != std::string::npos)
                break;
            seastar::yield().get();
        }
        const auto restoring = request("GET /v1/health/ready");
        EXPECT_NE(restoring.find("503"), std::string::npos);
        EXPECT_NE(
          restoring.find(R"("restoring":["wal_ceiling"])"), std::string::npos);
        EXPECT_NE(
          restoring.find(R"("devices":{"wal_ceiling":[2]})"),
          std::string::npos);
        const auto released = restore_now.nanoseconds();
        kwaque::runtime::testing::pass_until(
          deadlines, restore_now, released + 10'000'000'000 - 1);
        EXPECT_TRUE(settle(false, wal));
        // An exact deadline ends within one 1 ms tick of the wheel.
        kwaque::runtime::testing::pass_until(
          deadlines, restore_now, released + 10'001'000'000);
        EXPECT_TRUE(settle(true, 0));
        EXPECT_NE(
          request("GET /v1/health/ready").find("200 OK"), std::string::npos);
        const std::vector<std::pair<bool, readiness_reasons>> expected{
          {true, 0},
          {false, wal},
          {true, 0},
        };
        EXPECT_EQ(seen, expected);
    } catch (...) {
        failure = std::current_exception();
    }
    server.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

TEST(AdminResourceTest, FragmentedParserAppliesLimitsAcrossReadBoundaries) {
    const std::array requests{
      std::string("GET / HTTP/1.1\r\nHeader: okay\r\n\r\n"),
      std::string("GET /01234567890123456789 HTTP/1.1\r\n\r\n"),
      std::string("GET /\na\n") + std::string(100, 'x') + " HTTP/1.1\r\n\r\n",
      std::string("GET /\ra\r") + std::string(100, 'x') + " HTTP/1.1\r\n\r\n",
      std::string("GET / HTTP/1.1\r\nA: b\r\nA: c\r\nA: d\r\n\r\n"),
    };
    for (std::size_t index = 0; index < requests.size(); ++index) {
        seastar::http_request_parser parser;
        parser.set_limits(24, 64, 2);
        parser.init();
        bool completed = false;
        for (char byte : requests[index]) {
            if (parser.parse(&byte, &byte + 1, nullptr) != nullptr) {
                completed = true;
                break;
            }
        }
        EXPECT_TRUE(completed);
        EXPECT_EQ(parser.failed(), index != 0);
    }
}

TEST(AdminResourceTest, MetadataIsRejectedBeforeCallingMetricProducers) {
    unsigned calls = 0;
    metrics::metric_groups group;
    group.add_group(
      "admin_limit_probe",
      {
        metrics::make_gauge(
          "value",
          [&calls] { return ++calls; },
          metrics::description(seastar::sstring(std::string(4097, 'x')))),
      });
    EXPECT_THROW(
      metrics::impl::get_values(
        metrics::impl::default_handle(), metrics::impl::snapshot_limits{}),
      std::length_error);
    EXPECT_EQ(calls, 0U);
}

TEST(AdminResourceTest, SnapshotByteCapChargesDequeBlocksBeforeSampling) {
    constexpr int handle = 17;
    unsigned calls = 0;
    metrics::metric_groups group{handle};
    for (unsigned index = 0; index < 32; ++index) {
        group.add_group(
          "capacity_" + seastar::to_sstring(index),
          {metrics::make_gauge("value", [&calls] { return ++calls; })});
    }
    metrics::impl::snapshot_limits limits;
    // Each family owns a value deque block even with only one scalar. These
    // blocks cannot fit into 64 KiB; rejecting them must precede callbacks.
    limits.value_bytes = 64_KiB;
    EXPECT_THROW(metrics::impl::get_values(handle, limits), std::length_error);
    EXPECT_EQ(calls, 0U);
    limits.value_bytes = kwaque::admin::metrics_snapshot_bytes;
    const auto before = seastar::memory::stats().allocated_memory();
    auto accepted = metrics::impl::get_values(handle, limits);
    EXPECT_EQ(calls, 32U);
#if !defined(SEASTAR_DEFAULT_ALLOCATOR)
    const auto after = seastar::memory::stats().allocated_memory();
    EXPECT_LE(after - before, limits.metadata_bytes + limits.value_bytes);
#else
    static_cast<void>(before);
#endif
    accepted.destroy().get();
}

// The snapshot's byte bounds hold every family and series the metric budgets
// let a broker shard register, each at its longest.
// The I/O queue's share of a shard's metrics, at its most and with every
// mount point at the longest the broker starts with, is held by the prices the
// admin gives it: the case fails if its bound or its prices are too small.
TEST(AdminResourceTest, ASnapshotHoldsTheIoQueuesAtTheirBound) {
    constexpr int handle = 20;
    metrics::metric_groups group{handle};
    kwaque::admin::detail::register_io_queue_share(group);
    const auto registered = kwaque::admin::detail::metrics_registered(handle);
    ASSERT_EQ(registered.families, kwaque::metric_io_queue_families);
    ASSERT_EQ(registered.series, kwaque::metric_io_queue_series);
    metrics::impl::snapshot_limits limits;
    limits.families = kwaque::metric_io_queue_families;
    limits.series = kwaque::metric_io_queue_series;
    limits.metadata_bytes
      = kwaque::admin::metrics_snapshot_registry_metadata_bytes
        + kwaque::metric_io_queue_families
            * kwaque::admin::metrics_snapshot_io_queue_family_metadata_bytes
        + kwaque::metric_io_queue_series
            * kwaque::admin::metrics_snapshot_io_queue_series_metadata_bytes;
    limits.value_bytes
      = kwaque::admin::metrics_snapshot_registry_value_bytes
        + kwaque::metric_io_queue_families
            * kwaque::admin::metrics_snapshot_io_queue_family_value_bytes;
    auto accepted = metrics::impl::get_values(handle, limits);
    accepted.destroy().get();
}

// The build information's series, its labels at their bounds, is held by the
// price the admin gives it: the case fails if that price is too small.
TEST(AdminResourceTest, ASnapshotHoldsTheBuildInformationAtItsBounds) {
    constexpr int handle = 21;
    metrics::metric_groups group{handle};
    kwaque::admin::detail::register_build_info_at_bounds(group);
    const auto registered = kwaque::admin::detail::metrics_registered(handle);
    ASSERT_EQ(registered.families, kwaque::metric_build_info_families);
    ASSERT_EQ(registered.series, kwaque::metric_build_info_series);
    metrics::impl::snapshot_limits limits;
    limits.families = kwaque::metric_build_info_families;
    limits.series = kwaque::metric_build_info_series;
    limits.metadata_bytes
      = kwaque::admin::metrics_snapshot_registry_metadata_bytes
        + kwaque::admin::metrics_snapshot_family_metadata_bytes
        + kwaque::admin::metrics_snapshot_build_info_series_metadata_bytes;
    limits.value_bytes = kwaque::admin::metrics_snapshot_registry_value_bytes
                         + kwaque::admin::metrics_snapshot_family_value_bytes;
    auto accepted = metrics::impl::get_values(handle, limits);
    accepted.destroy().get();
}

TEST(AdminResourceTest, ASnapshotHoldsEverythingTheMetricBudgetsAllow) {
    constexpr int handle = 19;
    metrics::metric_groups group{handle};
    kwaque::admin::detail::register_io_queue_share(group);
    kwaque::admin::detail::register_build_info_at_bounds(group);
    kwaque::admin::detail::register_metric_budgets(
      group, kwaque::admin::detail::metrics_registered(handle));
    const auto registered = kwaque::admin::detail::metrics_registered(handle);
    ASSERT_EQ(registered.families, kwaque::metric_shard_families_cap);
    ASSERT_EQ(registered.series, kwaque::metric_shard_series_cap);
    auto accepted = metrics::impl::get_values(
      handle, kwaque::admin::detail::snapshot_limits());
    accepted.destroy().get();
    // Seastar's own bounds hold no such shard: the admin's are its own.
    EXPECT_THROW(
      metrics::impl::get_values(handle, metrics::impl::snapshot_limits{}),
      std::length_error);
}

TEST(AdminResourceTest, BoundedSnapshotReplacesCleanUnboundedCacheCapacity) {
    constexpr int handle = 18;
    metrics::metric_groups group{handle};
    for (unsigned index = 0; index < 128; ++index) {
        group.add_group(
          "cache_history_" + seastar::to_sstring(index),
          {metrics::make_gauge("value", [] { return 1; })});
    }
    auto expanded = metrics::impl::get_values(handle);
    expanded.destroy().get();
    auto implementation = metrics::impl::get_local_impl(handle);
    const auto previous_capacity = implementation->functions().capacity();
    ASSERT_GE(previous_capacity, 128U);

    group.clear();
    group.add_group(
      "cache_history_small", {metrics::make_gauge("value", [] { return 1; })});
    auto smaller = metrics::impl::get_values(handle);
    smaller.destroy().get();
    ASSERT_EQ(implementation->functions().size(), 1U);
    ASSERT_EQ(implementation->functions().capacity(), previous_capacity);

    auto bounded = metrics::impl::get_values(
      handle, metrics::impl::snapshot_limits{});
    EXPECT_LT(implementation->functions().capacity(), previous_capacity);
    auto metadata = bounded->metadata;
    bounded.destroy().get();
    // Retain the metadata reference to make identity reuse deterministic.
    static_cast<void>(implementation->functions());
    auto repeated = metrics::impl::get_values(
      handle, metrics::impl::snapshot_limits{});
    EXPECT_EQ(repeated->metadata.get(), metadata.get());
    repeated.destroy().get();
}

TEST(AdminResourceTest, HistogramLimitFailureReleasesSnapshotCapacity) {
    metrics::metric_groups group;
    group.add_group(
      "admin_limit_probe",
      {
        metrics::make_histogram(
          "value",
          [] {
              metrics::histogram histogram;
              histogram.buckets.resize(129);
              return histogram;
          }),
      });
    EXPECT_THROW(
      metrics::impl::get_values(
        metrics::impl::default_handle(), metrics::impl::snapshot_limits{}),
      std::length_error);
    group.clear();
    auto snapshot = metrics::impl::get_values(
      metrics::impl::default_handle(), metrics::impl::snapshot_limits{});
    snapshot.destroy().get();
}

TEST(AdminResourceTest, MetricsRejectsRegexAndCapsStreamedOutput) {
    server_fixture fixture;
    seastar::prometheus::config config;
    config.snapshot_bounds.emplace();
    config.max_response_bytes = 64;
    seastar::prometheus::add_prometheus_routes(fixture.server, config).get();
    {
        client connection(fixture.address);
        connection.send("GET /metrics?shard=(a%2B)%2B HTTP/1.1\r\n\r\n");
        EXPECT_NE(
          connection.response().find("400 Bad Request"), std::string::npos);
    }
    {
        client connection(fixture.address);
        connection.send("GET /metrics HTTP/1.1\r\n\r\n");
        const auto response = connection.response();
        EXPECT_LT(response.size(), 4096U);
        EXPECT_NE(
          response.find("Transfer-Encoding: chunked"), std::string::npos);
        EXPECT_FALSE(response.ends_with("0\r\n\r\n"));
        EXPECT_GT(fixture.server.reply_errors(), 0U);
    }
    auto snapshot = metrics::impl::get_values(
      metrics::impl::default_handle(), config.snapshot_bounds);
    snapshot.destroy().get();
}

constexpr int aggregation_probe_handle = 7;

class discarded_output final : public seastar::data_sink_impl {
public:
    seastar::future<> put(std::span<seastar::temporary_buffer<char>>) override {
        return seastar::make_ready_future<>();
    }
    seastar::future<> close() override {
        return seastar::make_ready_future<>();
    }
    std::size_t buffer_size() const noexcept override { return 4096; }
};

class requested_preemption final {
public:
    requested_preemption()
      : previous_(seastar::internal::get_need_preempt_var()) {
        monitor_.head.store(1, std::memory_order_relaxed);
        monitor_.tail.store(0, std::memory_order_relaxed);
        seastar::internal::set_need_preempt_var(&monitor_);
    }
    ~requested_preemption() {
        seastar::internal::set_need_preempt_var(previous_);
    }

private:
    seastar::internal::preemption_monitor monitor_{};
    const seastar::internal::preemption_monitor* previous_;
};

class control_progress final {
public:
    ~control_progress() {
        preemption_.reset();
        if (pending_) {
            pending_->get();
        }
    }

    void request() {
        if (!pending_) {
            // Request cooperation only after formatting has started, so an
            // earlier cross-shard collection yield cannot satisfy this probe.
            preemption_.emplace();
            pending_.emplace(
              seastar::yield().then([this] { progressed_ = true; }));
        }
    }

    bool progressed() const noexcept { return progressed_; }

private:
    std::optional<requested_preemption> preemption_;
    std::optional<seastar::future<>> pending_;
    bool progressed_{false};
};

TEST(AdminResourceTest, FilteredFamiliesYieldWithoutWritingAnySeries) {
    metrics::metric_groups group{aggregation_probe_handle};
    for (unsigned index = 0; index < 64; ++index) {
        group.add_group(
          "filtered_" + seastar::to_sstring(index),
          {metrics::make_gauge("value", [] { return 1; })});
    }
    control_progress control;
    bool observed_progress = false;
    seastar::prometheus::config config;
    config.handle = aggregation_probe_handle;
    config.snapshot_bounds.emplace();
    prometheus_test_fixture::write(
      std::move(config),
      {.filter = [](const auto&) { return true; },
       .family_filter =
         [&](std::string_view) {
             control.request();
             observed_progress = observed_progress || control.progressed();
             return false;
         },
       .use_protobuf_format = false,
       .show_help = false,
       .enable_aggregation = false},
      seastar::output_stream<char>{
        seastar::data_sink{std::make_unique<discarded_output>()}})
      .get();
    EXPECT_TRUE(observed_progress);
}

TEST(AdminResourceTest, EmptySeriesYieldBeforeTheNextVisibleSeries) {
    metrics::metric_groups group{aggregation_probe_handle};
    const metrics::label series{"series"};
    for (unsigned index = 0; index < 128; ++index) {
        group.add_group(
          "empty_probe",
          {metrics::make_gauge(
             "value",
             [index] { return index == 127 ? 1 : 0; },
             metrics::description{},
             {series(
               index == 127 ? seastar::sstring{"z"}
                            : "a" + seastar::to_sstring(index))})
             .set_skip_when_empty()});
    }
    control_progress control;
    bool observed_progress = false;
    seastar::prometheus::config config;
    config.handle = aggregation_probe_handle;
    config.snapshot_bounds.emplace();
    prometheus_test_fixture::write(
      std::move(config),
      {.filter =
         [&](const auto&) {
             observed_progress = control.progressed();
             return true;
         },
       .family_filter =
         [&](std::string_view) {
             control.request();
             return true;
         },
       .use_protobuf_format = false,
       .show_help = false,
       .enable_aggregation = false},
      seastar::output_stream<char>{
        seastar::data_sink{std::make_unique<discarded_output>()}})
      .get();
    EXPECT_TRUE(observed_progress);
}

class snapshot_source final {
public:
    explicit snapshot_source(int handle)
      : handle_(handle)
      , group_(handle) {
        group_.add_group(
          "admin_snapshot_probe",
          {metrics::make_gauge("sample", [this] { return ++samples_; })});
    }

    void hold() {
        held_.emplace(
          metrics::impl::get_values(handle_, metrics::impl::snapshot_limits{}));
    }

    seastar::future<> release() {
        if (held_) {
            co_await held_->destroy();
            held_.reset();
        }
    }

    bool busy() {
        try {
            auto snapshot = metrics::impl::get_values(
              handle_, metrics::impl::snapshot_limits{});
            // This pointer was created on this shard; native destruction is
            // synchronous here. Never hold probe admission across a yield.
            snapshot.destroy().get();
            return false;
        } catch (const std::runtime_error& error) {
            if (
              std::string_view(error.what())
              == "metrics snapshot capacity exhausted") {
                return true;
            }
            throw;
        }
    }

    unsigned samples() const noexcept { return samples_; }

    void add_large_output() {
        const metrics::label series{"series"};
        // Keep one 128-bucket sample below 64 KiB while the complete scrape
        // still exceeds the deliberately constrained socket buffers.
        for (unsigned index = 0; index < 8; ++index) {
            group_.add_group(
              "admin_parked_output",
              {metrics::make_histogram(
                "value",
                [] {
                    metrics::histogram histogram;
                    histogram.sample_count = 1;
                    histogram.sample_sum = 1;
                    histogram.buckets.resize(128);
                    for (std::size_t bucket = 0;
                         bucket < histogram.buckets.size();
                         ++bucket) {
                        histogram.buckets[bucket] = metrics::histogram_bucket{
                          1, static_cast<double>(bucket + 1)};
                    }
                    return histogram;
                },
                metrics::description{},
                {series(
                  seastar::sstring{std::string(256, 'x')}
                  + seastar::to_sstring(index))})});
        }
    }

    seastar::future<> stop() {
        co_await release();
        group_.clear();
    }

private:
    int handle_;
    metrics::metric_groups group_;
    std::optional<seastar::foreign_ptr<metrics::impl::values_reference>> held_;
    unsigned samples_{0};
};

TEST(AdminResourceTest, LaterShardRejectionReleasesEarlierCollectedSnapshot) {
    ASSERT_GE(seastar::this_smp_shard_count(), 2U);
    seastar::sharded<snapshot_source> sources;
    sources.start(aggregation_probe_handle).get();
    std::exception_ptr failure;
    try {
        sources.invoke_on(1, &snapshot_source::hold).get();
        const auto before = sources.local().samples();
        server_fixture fixture;
        seastar::prometheus::config config;
        config.handle = aggregation_probe_handle;
        config.snapshot_bounds.emplace();
        // Shard 1's slot stays held, so the scrape's wait for it can only
        // time out; a short wait keeps that rejection prompt.
        config.snapshot_wait_timeout = 100ms;
        seastar::prometheus::add_prometheus_routes(fixture.server, config)
          .get();
        client connection(fixture.address);
        connection.send("GET /metrics HTTP/1.1\r\n\r\n");
        EXPECT_FALSE(connection.response().ends_with("0\r\n\r\n"));
        EXPECT_GT(sources.local().samples(), before);
        EXPECT_FALSE(sources.local().busy());
        EXPECT_TRUE(sources.invoke_on(1, &snapshot_source::busy).get());
        sources.invoke_on(1, &snapshot_source::release).get();
        EXPECT_FALSE(sources.invoke_on(1, &snapshot_source::busy).get());
    } catch (...) {
        failure = std::current_exception();
    }
    sources.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

TEST(AdminResourceTest, AdminStopDrainsParkedExporterAndForeignSnapshots) {
    ASSERT_GE(seastar::this_smp_shard_count(), 2U);
    seastar::sharded<snapshot_source> sources;
    sources.start(metrics::impl::default_handle()).get();
    restore_deadlines deadlines{256};
    kwaque::admin::admin_server server;
    std::exception_ptr failure;
    try {
        sources.invoke_on_all(&snapshot_source::add_large_output).get();
        const auto endpoint = kwaque::admin::detail::lease_loopback_endpoint();
        server
          .start(
            endpoint.address,
            endpoint.port,
            seastar::this_smp_shard_count(),
            restores_on(deadlines))
          .get();
        client connection(endpoint.socket());
        const int receive_bytes = 1024;
        connection.socket.set_sockopt(
          SOL_SOCKET, SO_RCVBUF, &receive_bytes, sizeof(receive_bytes));
        auto& native
          = kwaque::admin::detail::admin_server_test_access::native_server(
            server);
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        std::uint64_t configured = 0;
        while (configured == 0 && std::chrono::steady_clock::now() < deadline) {
            configured
              = native.server()
                  .map_reduce0(
                    [](httpd::http_server& shard) {
                        httpd::http_server_tester::set_connection_send_buffer(
                          shard, 4096);
                        return shard.current_connections();
                    },
                    std::uint64_t{0},
                    std::plus<>{})
                  .get();
            seastar::sleep(1ms).get();
        }
        if (configured != 1) {
            throw std::runtime_error("admin output socket was not prepared");
        }
        connection.send("GET /metrics?__aggregate__=false HTTP/1.1\r\n\r\n");
        std::string prefix;
        while (prefix.find("admin_parked_output_value") == std::string::npos) {
            auto bytes = connection.input.read().get();
            if (bytes.empty() || prefix.size() + bytes.size() > 16_KiB) {
                throw std::runtime_error("exporter did not start its body");
            }
            prefix.append(bytes.get(), bytes.size());
        }
        bool all_busy = false;
        const auto busy_deadline = std::chrono::steady_clock::now() + 2s;
        while (!all_busy && std::chrono::steady_clock::now() < busy_deadline) {
            all_busy = sources
                         .map_reduce0(
                           &snapshot_source::busy, true, std::logical_and<>{})
                         .get();
            seastar::sleep(1ms).get();
        }
        if (!all_busy) {
            throw std::runtime_error(
              "exporter did not retain source snapshots");
        }
        // The real owner's stop must release these before destroying its group.
        EXPECT_GT(
          sources
            .map_reduce0(
              [](snapshot_source&) { return admin_group_metrics(); },
              std::size_t{0},
              std::plus<>{})
            .get(),
          0U);
        server.begin_shutdown().get();
        server.stop().get();
        EXPECT_FALSE(
          sources
            .map_reduce0(&snapshot_source::busy, false, std::logical_or<>{})
            .get());
        EXPECT_EQ(
          sources
            .map_reduce0(
              [](snapshot_source&) { return admin_group_metrics(); },
              std::size_t{0},
              std::plus<>{})
            .get(),
          0U);
    } catch (...) {
        failure = std::current_exception();
    }
    server.stop().get();
    sources.stop().get();
    if (failure) {
        std::rethrow_exception(failure);
    }
}

void register_aggregation_probe(
  metrics::metric_groups& group,
  std::size_t series,
  std::size_t retained_groups) {
    const metrics::label source{"source"};
    const metrics::label bucket{"bucket"};
    const std::vector<metrics::label> aggregate{
      source, metrics::label{"shard"}};
    for (std::size_t index = 0; index < series; ++index) {
        group.add_group(
          "admin_aggregate_probe",
          {
            metrics::make_gauge(
              "value",
              [] { return 1.0; },
              metrics::description{},
              {source(index), bucket(index % retained_groups)})
              .aggregate(aggregate),
          });
    }
}

TEST(
  AdminResourceTest, AggregationChargesRetainedGroupsRatherThanRepeatedInputs) {
    metrics::metric_groups group{aggregation_probe_handle};
    // 512 input samples exceed 64 KiB when charged individually, but merge
    // into only eight retained groups, each containing the sum of 64 samples.
    register_aggregation_probe(group, 512, 8);
    server_fixture fixture;
    seastar::prometheus::config config;
    config.handle = aggregation_probe_handle;
    config.snapshot_bounds.emplace();
    seastar::prometheus::add_prometheus_routes(fixture.server, config).get();
    client connection(fixture.address);
    connection.send(
      "GET /metrics?__name__=admin_aggregate_probe_value HTTP/1.1\r\n\r\n");
    const auto response = connection.response();
    EXPECT_NE(response.find("200 OK"), std::string::npos);
    EXPECT_TRUE(response.ends_with("0\r\n\r\n"));
    EXPECT_EQ(fixture.server.reply_errors(), 0U);
    for (std::size_t bucket = 0; bucket < 8; ++bucket) {
        EXPECT_NE(
          response.find("bucket=\"" + std::to_string(bucket) + "\"} 64.000000"),
          std::string::npos);
    }
    EXPECT_EQ(response.find("source=\""), std::string::npos);
}

TEST(AdminResourceTest, AggregationChargesHistogramGrowthOncePerRetainedGroup) {
    metrics::metric_groups group{aggregation_probe_handle};
    const metrics::label source{"source"};
    const std::vector<metrics::label> aggregate{
      source, metrics::label{"shard"}};
    for (std::size_t index = 0; index < 96; ++index) {
        group.add_group(
          "admin_aggregate_probe",
          {
            metrics::make_histogram(
              "value",
              [index] {
                  metrics::histogram histogram;
                  histogram.sample_count = 1;
                  histogram.sample_sum = 1;
                  histogram.buckets.resize(index == 0 ? 1 : 128);
                  for (std::size_t bucket = 0;
                       bucket < histogram.buckets.size();
                       ++bucket) {
                      histogram.buckets[bucket] = metrics::histogram_bucket{
                        1, static_cast<double>(bucket + 1)};
                  }
                  return histogram;
              },
              metrics::description{},
              {source(index)})
              .aggregate(aggregate),
          });
    }
    server_fixture fixture;
    seastar::prometheus::config config;
    config.handle = aggregation_probe_handle;
    config.snapshot_bounds.emplace();
    seastar::prometheus::add_prometheus_routes(fixture.server, config).get();
    client connection(fixture.address);
    connection.send(
      "GET /metrics?__name__=admin_aggregate_probe_value HTTP/1.1\r\n\r\n");
    const auto response = connection.response();
    EXPECT_TRUE(response.ends_with("0\r\n\r\n"));
    EXPECT_EQ(fixture.server.reply_errors(), 0U);
    EXPECT_NE(
      response.find("admin_aggregate_probe_value_count{} 96"),
      std::string::npos);
}

TEST(AdminResourceTest, AggregationRejectsExcessDistinctRetainedGroups) {
    metrics::metric_groups group{aggregation_probe_handle};
    register_aggregation_probe(group, 256, 256);
    server_fixture fixture;
    seastar::prometheus::config config;
    config.handle = aggregation_probe_handle;
    config.snapshot_bounds.emplace();
    seastar::prometheus::add_prometheus_routes(fixture.server, config).get();
    client connection(fixture.address);
    connection.send(
      "GET /metrics?__name__=admin_aggregate_probe_value HTTP/1.1\r\n\r\n");
    const auto response = connection.response();
    EXPECT_FALSE(response.ends_with("0\r\n\r\n"));
    EXPECT_GT(fixture.server.reply_errors(), 0U);
    auto snapshot = metrics::impl::get_values(
      config.handle, config.snapshot_bounds);
    snapshot.destroy().get();
}

// The admin's start keeps the I/O queue's families an operator reads and drops
// every other by name: each scheduling group that issues I/O on a queue then
// has a series of each kept per-class family there, the queue one of its own,
// and no other I/O-queue series is enabled.
TEST(AdminResourceTest, TheIoQueueKeepsTheFamiliesAnOperatorReads) {
    namespace metrics = seastar::metrics;
    kwaque::admin::admin_server server;
    restore_deadlines deadlines{256};
    server
      .start(
        "127.0.0.1", 0, seastar::this_smp_shard_count(), restores_on(deadlines))
      .get();
    constexpr std::size_t groups_writing = 3;
    std::vector<seastar::scheduling_group> groups;
    for (std::size_t i = 0; i != groups_writing; ++i)
        groups.push_back(
          seastar::create_scheduling_group("io_kept_" + std::to_string(i), 100)
            .get());
    const auto* directory = std::getenv("TEST_TMPDIR");
    ASSERT_NE(directory, nullptr);
    const auto path = std::filesystem::path{directory} / "io-queue-kept";
    auto file = seastar::open_file_dma(
                  path.string(),
                  seastar::open_flags::rw | seastar::open_flags::create)
                  .get();
    auto block = seastar::temporary_buffer<char>::aligned(4096, 4096);
    std::fill_n(block.get_write(), block.size(), 'k');
    for (const auto group : groups)
        seastar::with_scheduling_group(group, [&file, &block] {
            return file.dma_write(0, block.get(), block.size())
              .discard_result();
        }).get();
    file.close().get();
    std::filesystem::remove(path);
    std::set<std::string, std::less<>> families;
    std::size_t per_class = 0;
    std::size_t per_queue = 0;
    for (const auto& [name, family] : metrics::impl::get_value_map()) {
        if (!name.starts_with("io_queue_")) continue;
        for (const auto& [identity, metric] : family) {
            if (!metric || !metric->is_enabled()) continue;
            families.insert(std::string{name});
            if (identity.labels().contains("class"))
                ++per_class;
            else
                ++per_queue;
        }
    }
    const std::set<std::string, std::less<>> kept{
      kwaque::metric_io_queue_kept.begin(), kwaque::metric_io_queue_kept.end()};
    EXPECT_EQ(families, kept);
    // Every group that wrote, on the one queue the test's files are on, and
    // the queue's own: within the bound a broker reserves.
    EXPECT_GE(per_class, 2 * groups_writing);
    EXPECT_GE(per_queue, 1U);
    EXPECT_LE(per_class + per_queue, kwaque::metric_io_queue_series);
    server.begin_shutdown().get();
    server.stop().get();
    for (const auto group : groups)
        seastar::destroy_scheduling_group(group).get();
}

TEST(
  AdminResourceTest, LifecycleRejectsMissingReserveAndReleasesSchedulingGroup) {
    restore_deadlines deadlines{256};
    {
        kwaque::admin::admin_server invalid;
        EXPECT_THROW(
          invalid
            .start(
              "127.0.0.1",
              0,
              seastar::this_smp_shard_count(),
              restores_on(deadlines),
              nullptr,
              0)
            .get(),
          std::invalid_argument);
        invalid.stop().get();
    }
    for (unsigned attempt = 0; attempt < 2; ++attempt) {
        EXPECT_EQ(admin_group_metrics(), 0U);
        kwaque::admin::admin_server server;
        server
          .start(
            "127.0.0.1",
            0,
            seastar::this_smp_shard_count(),
            restores_on(deadlines))
          .get();
        EXPECT_GT(admin_group_metrics(), 0U);
        server.begin_shutdown().get();
        server.stop().get();
        EXPECT_EQ(admin_group_metrics(), 0U);
    }
}

} // namespace
