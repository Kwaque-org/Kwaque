#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/internal/poll.hh>
#include <seastar/core/memory.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/testing/test_case.hh>
#include <seastar/util/alloc_failure_injector.hh>
#include <seastar/util/later.hh>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdlib>
#include <string_view>
#include <utility>
#include <vector>

SEASTAR_TEST_CASE(reactor_runs_a_coroutine) {
    BOOST_REQUIRE_EQUAL(seastar::this_shard_id(), 0U);
    co_return;
}

SEASTAR_TEST_CASE(reactor_uses_expected_allocation_policy_and_build_profile) {
#if defined(SEASTAR_DEFAULT_ALLOCATOR)
    constexpr bool native_allocator = false;
#else
    constexpr bool native_allocator = true;
#endif
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    constexpr bool allocation_injection = true;
#else
    constexpr bool allocation_injection = false;
#endif
#if defined(__OPTIMIZE__)
    constexpr bool optimized = true;
#else
    constexpr bool optimized = false;
#endif
#if __has_feature(address_sanitizer)
    constexpr bool address_sanitized = true;
#else
    constexpr bool address_sanitized = false;
#endif
#if __has_feature(undefined_behavior_sanitizer)
    constexpr bool undefined_behavior_sanitized = true;
#else
    constexpr bool undefined_behavior_sanitized = false;
#endif
    constexpr bool sanitized = address_sanitized
                               || undefined_behavior_sanitized;
#if defined(SEASTAR_DEBUG)
    constexpr bool seastar_debug = true;
#else
    constexpr bool seastar_debug = false;
#endif
#if _LIBCPP_HARDENING_MODE == _LIBCPP_HARDENING_MODE_EXTENSIVE
    constexpr bool libcxx_hardened = true;
#else
    constexpr bool libcxx_hardened = false;
#endif
    BOOST_CHECK_EQUAL(
      seastar::memory::is_abort_on_allocation_failure(), native_allocator);
    BOOST_CHECK(native_allocator || !allocation_injection);

    struct profile_field final {
        const char* environment;
        const char* actual;
    };
    const std::array fields{
      profile_field{
        "KWAQUE_EXPECT_TEST_ALLOCATOR", native_allocator ? "native" : "system"},
      profile_field{
        "KWAQUE_EXPECT_TEST_INJECTION",
        allocation_injection ? "true" : "false"},
      profile_field{
        "KWAQUE_EXPECT_TEST_OPTIMIZED", optimized ? "true" : "false"},
      profile_field{
        "KWAQUE_EXPECT_TEST_SANITIZED", sanitized ? "true" : "false"}};
    std::size_t expected_fields = 0;
    for (const auto& field : fields) {
        if (const auto* expected = std::getenv(field.environment)) {
            ++expected_fields;
            BOOST_CHECK_MESSAGE(
              std::string_view{field.actual} == expected,
              field.environment << ": expected " << expected << ", observed "
                                << field.actual);
        }
    }
    BOOST_CHECK_MESSAGE(
      expected_fields == 0 || expected_fields == fields.size(),
      "specify all four validation profile expectations");
    if (expected_fields == fields.size()) {
        BOOST_CHECK_MESSAGE(
          seastar_debug == !native_allocator,
          "Seastar debug checks must accompany the system allocator");
        BOOST_CHECK_MESSAGE(
          libcxx_hardened == !(optimized && !sanitized),
          "libc++ hardening must be enabled in every non-release profile");
    }
    if (
      const auto* expected = std::getenv("KWAQUE_EXPECT_TEST_SANITIZED");
      expected != nullptr && std::string_view{expected} == "true") {
        BOOST_CHECK_MESSAGE(
          address_sanitized, "sanitizer profile requires ASan");
        BOOST_CHECK_MESSAGE(
          undefined_behavior_sanitized, "sanitizer profile requires UBSan");
    }
    co_return;
}

// A poller is made, added and removed by noexcept code, the adding and the
// removing in tasks the reactor runs later; none of them may meet an armed
// allocation failure, or the process ends. More pollers than the reactor's
// own grow its poller list while a failure is armed.
SEASTAR_TEST_CASE(reactor_pollers_come_and_go_while_a_failure_is_armed) {
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    auto& injector = seastar::memory::local_failure_injector();
    constexpr std::size_t count = 64;
    std::vector<seastar::internal::poller> pollers;
    pollers.reserve(count);
    for (std::size_t i = 0; i != count; ++i) {
        auto poll = seastar::internal::make_pollfn([] { return false; });
        injector.fail_after(0);
        pollers.emplace_back(std::move(poll));
        co_await seastar::yield();
        injector.cancel();
    }
    injector.fail_after(0);
    pollers.clear();
    co_await seastar::yield();
    injector.cancel();
#endif
    co_return;
}
