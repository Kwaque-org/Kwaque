load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "file_system_contract",
    testonly = True,
    hdrs = ["file_system_contract.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":cleanup",
        "//src/runtime:file",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "environment_component",
    testonly = True,
    hdrs = ["environment_component.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/observability:event",
        "//src/observability:event_sink_concept",
        "//src/resource:resource_manager",
        "//src/runtime:environment",
        "//src/runtime:task_scope",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "environment_contract",
    testonly = True,
    hdrs = ["environment_contract.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":cleanup",
        ":environment_component",
        "//src/base:error",
        "//src/observability:event_sink_concept",
        "//src/resource:resource_manager",
        "//src/runtime:environment",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "production_environment_component",
    testonly = True,
    srcs = ["production_environment_component.cc"],
    visibility = ["//src/runtime/tests:__pkg__"],
    deps = [
        ":environment_contract",
        "//src/observability:event_sink",
        "//src/runtime/production:environment",
    ],
)

kwaque_cc_library(
    name = "simulation_environment_component",
    testonly = True,
    srcs = ["simulation_environment_component.cc"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":environment_contract",
        "//src/simulation:environment",
        "//src/simulation:structured_event_sink",
    ],
)

kwaque_cc_library(
    name = "environment_lifecycle_contract",
    testonly = True,
    hdrs = ["environment_lifecycle_contract.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/runtime:environment",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "network_contract",
    testonly = True,
    hdrs = [
        "network_contract.h",
        "network_contract_failure_cases.h",
    ],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":cleanup",
        "//src/base",
        "//src/bytes:fragmented_buffer_builder",
        "//src/runtime:abort_subscription",
        "//src/runtime:network",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "dns_contract",
    testonly = True,
    hdrs = ["dns_contract.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/runtime:dns",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "contract_backends",
    testonly = True,
    hdrs = ["contract_backends.h"],
    visibility = ["//src/runtime/tests:__pkg__"],
    deps = [
        ":hand_alarm",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/runtime:alarm",
        "//src/runtime:cross_shard",
        "//src/runtime:deadlines",
        "//src/runtime:environment",
        "//src/runtime:fault",
        "//src/runtime:shard_identity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "hand_alarm",
    testonly = True,
    hdrs = ["hand_alarm.h"],
    visibility = [
        "//src/admin:__pkg__",
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/runtime:alarm",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "dns_test_server",
    testonly = True,
    hdrs = ["dns_test_server.h"],
    visibility = ["//src/runtime/tests:__pkg__"],
    deps = [
        "//src/runtime:dns",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "cleanup",
    testonly = True,
    hdrs = ["cleanup.h"],
    visibility = [
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/runtime:error",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shard_timer",
    testonly = True,
    hdrs = ["shard_timer.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/runtime:error",
        "//src/runtime:time",
        "//src/runtime:timer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "native_shard_timer",
    testonly = True,
    hdrs = ["native_shard_timer.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":shard_timer",
        "//src/runtime:deadlines",
        "//src/runtime/production:alarm",
        "//src/runtime/production:clocks",
        "//src/runtime/production:timer",
    ],
)
