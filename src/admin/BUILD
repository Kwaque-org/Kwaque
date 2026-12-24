load("//bazel:build.bzl", "kwaque_cc_library")
load("//bazel:test.bzl", "kwaque_cc_seastar_gtest", "kwaque_cc_test")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "admin_state",
    srcs = ["admin_state.cc"],
    hdrs = ["admin_state.h"],
    deps = [
        "//src/base:build_info",
        "//src/base:invariant",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "admin_responses",
    srcs = ["admin_responses.cc"],
    hdrs = ["admin_responses.h"],
    deps = [
        "//src/base:build_info",
        "//src/base:readiness",
    ],
)

kwaque_cc_library(
    name = "admin_limits",
    hdrs = ["admin_limits.h"],
    visibility = ["//src/broker:__pkg__"],
    deps = [
        "//src/base",
        "//src/base:build_info",
        "//src/base:metric_schema",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "admin_server",
    srcs = ["admin_server.cc"],
    hdrs = ["admin_server.h"],
    visibility = ["//src/broker:__pkg__"],
    deps = [
        ":admin_limits",
        ":admin_responses",
        ":admin_state",
        "//src/base:invariant",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "admin_memory_test",
    timeout = "moderate",
    srcs = ["admin_memory_test.cc"],
    cpu = 2,
    memory = "256MiB",
    deps = [
        ":admin_limits",
        ":admin_server",
        ":admin_server_test_support",
        "//src/base",
        "//src/base:metric_schema",
    ],
)

kwaque_cc_library(
    name = "admin_server_test_support",
    testonly = True,
    hdrs = ["admin_server_test_support.h"],
    visibility = ["//src/broker:__pkg__"],
    deps = [
        ":admin_limits",
        ":admin_server",
        ":admin_state",
        "//src/base:build_info",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/runtime:deadlines",
        "//src/runtime:time",
        "//src/runtime/testing/contracts:hand_alarm",
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "admin_resource_test",
    timeout = "moderate",
    srcs = ["admin_resource_test.cc"],
    cpu = 2,
    memory = "256MiB",
    # Asserts upper bounds on real elapsed time around 100-400 ms timeouts.
    tags = ["exclusive"],
    deps = [
        ":admin_limits",
        ":admin_server",
        ":admin_server_test_support",
        "//src/base",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/runtime:deadlines",
        "//src/runtime:time",
        "//src/runtime/testing/contracts:hand_alarm",
    ],
)

kwaque_cc_seastar_gtest(
    name = "admin_state_test",
    srcs = ["admin_state_test.cc"],
    cpu = 1,
    memory = "128MiB",
    deps = [
        ":admin_server_test_support",
        ":admin_state",
        "//src/base:build_info",
        "//src/base:readiness",
        "//src/runtime:time",
    ],
)

kwaque_cc_test(
    name = "admin_responses_test",
    srcs = ["admin_responses_test.cc"],
    deps = [
        ":admin_responses",
        "//src/base:build_info",
        "//src/base:readiness",
    ],
)
