load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "storage_fault_key",
    hdrs = ["storage_fault_key.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":deterministic_random",
        "//src/codec:sha256",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:random",
    ],
)

kwaque_cc_library(
    name = "event_trace",
    srcs = ["event_trace.cc"],
    hdrs = [
        "determinism_version.h",
        "event_trace.h",
    ],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        "//src/base",
        "//src/base:invariant",
        "//src/runtime:buggify",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "event_trace_invariant_test_support",
    testonly = True,
    srcs = ["event_trace.cc"],
    hdrs = [
        "determinism_version.h",
        "event_trace.h",
    ],
    visibility = [
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:invariant_test_support",
        "//src/runtime:buggify",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "structured_event_sink",
    srcs = ["event_sink.cc"],
    hdrs = ["event_sink.h"],
    visibility = [
        "//src/runtime/testing/contracts:__pkg__",
        "//src/simulation:__subpackages__",
    ],
    deps = [
        "//src/observability:event",
        "//src/observability:event_log",
        "//src/observability:event_sequence",
        "//src/observability:event_sink_concept",
        "//src/runtime:error",
        "//src/runtime:shard_affinity",
    ],
)

kwaque_cc_library(
    name = "metrics",
    srcs = ["metrics.cc"],
    hdrs = ["metrics.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":event_trace",
        ":fake_dns",
        ":fake_file",
        ":fake_network",
        ":fault_schedule",
        ":scheduler",
        "//src/base:invariant",
        "//src/base:metric_schema",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "environment",
    testonly = True,
    srcs = ["environment.cc"],
    hdrs = ["environment.h"],
    visibility = [
        "//src/runtime/testing/contracts:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":alarm",
        ":buggify",
        ":deterministic_random",
        ":event_trace",
        ":fake_dns",
        ":fake_file",
        ":fake_network",
        ":fault_schedule",
        ":marks",
        ":metrics",
        ":scheduler",
        ":shard_set",
        ":structured_event_sink",
        ":timer",
        ":virtual_shard",
        ":virtual_time",
        "//src/base:invariant",
        "//src/codec:sha256",
        "//src/observability:event",
        "//src/observability:event_log",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:resource_test_support",
        "//src/runtime:deadlines",
        "//src/runtime:environment",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:shard_affinity",
        "//src/runtime:task_scope",
        "//src/runtime/testing/failure_probe",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "environment_test_support",
    testonly = True,
    hdrs = ["environment_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":environment",
        "@seastar",
    ],
)

# Runs the reactor thread as one virtual shard; only the simulation writes
# Kwaque's shard identity.
kwaque_cc_library(
    name = "virtual_shard",
    hdrs = ["virtual_shard.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        "//src/runtime:shard_identity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "scheduler",
    srcs = ["scheduler.cc"],
    hdrs = ["scheduler.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":event_trace",
        ":virtual_shard",
        "//src/base:invariant",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "scheduler_test_support",
    testonly = True,
    hdrs = ["scheduler_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [":scheduler"],
)

kwaque_cc_library(
    name = "scheduler_driver",
    testonly = True,
    hdrs = ["scheduler_driver.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":scheduler",
        ":virtual_shard",
        "//src/base:error",
        "//src/runtime/testing:reactor_tasks",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "scheduler_affinity_test_support",
    testonly = True,
    srcs = ["scheduler.cc"],
    hdrs = ["scheduler.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":event_trace_invariant_test_support",
        ":virtual_shard",
        "//src/base:invariant_test_support",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:shard_affinity_test_support",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "virtual_time",
    srcs = ["virtual_time.cc"],
    hdrs = ["virtual_time.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":scheduler",
        "//src/base:invariant",
        "//src/runtime:error",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "virtual_time_test_support",
    testonly = True,
    hdrs = ["virtual_time_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [":virtual_time"],
)

kwaque_cc_library(
    name = "virtual_time_invariant_test_support",
    testonly = True,
    srcs = ["virtual_time.cc"],
    hdrs = [
        "virtual_time.h",
        "virtual_time_test_support.h",
    ],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":scheduler_affinity_test_support",
        "//src/base:invariant_test_support",
        "//src/runtime:error",
        "//src/runtime:shard_affinity_test_support",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shard_set",
    srcs = ["shard_set.cc"],
    hdrs = ["shard_set.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":deterministic_random",
        ":scheduler",
        ":virtual_shard",
        "//src/base:invariant",
        "//src/runtime:cross_shard",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/runtime:waiting",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "buggify",
    srcs = ["buggify.cc"],
    hdrs = ["buggify.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":deterministic_random",
        ":event_trace",
        ":scheduler",
        "//src/base:invariant",
        "//src/runtime:buggify",
        "//src/runtime:error",
        "//src/runtime:random",
        "//src/runtime:shard_affinity",
    ],
)

kwaque_cc_library(
    name = "marks",
    hdrs = ["marks.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        "//src/base:invariant",
        "//src/runtime:marks",
        "//src/runtime:shard_affinity",
    ],
)

kwaque_cc_library(
    name = "alarm",
    srcs = ["alarm.cc"],
    hdrs = ["alarm.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":scheduler",
        "//src/base:invariant",
        "//src/runtime:alarm",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "timer",
    srcs = ["timer.cc"],
    hdrs = ["timer.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":scheduler",
        "//src/base:invariant",
        "//src/runtime:abort_subscription",
        "//src/runtime:error",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/runtime:timer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "philox",
    hdrs = ["philox.h"],
    visibility = ["//src/simulation:__subpackages__"],
)

kwaque_cc_library(
    name = "deterministic_random",
    srcs = ["deterministic_random.cc"],
    hdrs = ["deterministic_random.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":event_trace",
        ":philox",
        "//src/base:invariant",
        "//src/runtime:error",
        "//src/runtime:random",
    ],
)

kwaque_cc_library(
    name = "deterministic_random_test_support",
    testonly = True,
    hdrs = ["deterministic_random_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [":deterministic_random"],
)

kwaque_cc_library(
    name = "fault_schedule",
    srcs = ["fault_schedule.cc"],
    hdrs = ["fault_schedule.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":deterministic_random",
        ":event_trace",
        ":scheduler",
        "//src/base:invariant",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:random",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "bandwidth",
    srcs = ["bandwidth.cc"],
    hdrs = ["bandwidth.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        "//src/base",
        "//src/base:invariant",
        "//src/codec:sha256",
        "//src/runtime:error",
        "//src/runtime:time",
        "@boost//:multiprecision",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fake_file",
    srcs = ["fake_file.cc"],
    hdrs = ["fake_file.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":fault_schedule",
        ":scheduler",
        ":storage_fault_key",
        ":virtual_shard",
        "//src/base",
        "//src/base:invariant",
        "//src/codec:sha256",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_error_internal",
        "//src/runtime:file_flight",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@abseil-cpp//absl/container:btree",
        "@seastar",
        "@unordered_dense",
    ],
)

kwaque_cc_library(
    name = "fake_file_test_support",
    testonly = True,
    hdrs = ["fake_file_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [":fake_file"],
)

kwaque_cc_library(
    name = "fake_network",
    srcs = ["fake_network.cc"],
    hdrs = ["fake_network.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":bandwidth",
        ":deterministic_random",
        ":fault_schedule",
        ":scheduler",
        "//src/base",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/runtime:abort_subscription",
        "//src/runtime:error",
        "//src/runtime:network",
        "//src/runtime:random",
        "//src/runtime:shard_affinity",
        "//src/runtime:shard_identity",
        "//src/runtime:time",
        "@abseil-cpp//absl/container:btree",
        "@boost//:intrusive",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fake_network_test_support",
    testonly = True,
    hdrs = ["fake_network_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [":fake_network"],
)

kwaque_cc_library(
    name = "fake_dns",
    srcs = ["fake_dns.cc"],
    hdrs = ["fake_dns.h"],
    visibility = ["//src/simulation:__subpackages__"],
    deps = [
        ":event_trace",
        ":fault_schedule",
        ":scheduler",
        "//src/base",
        "//src/base:invariant",
        "//src/runtime:abort_subscription",
        "//src/runtime:dns",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@seastar",
    ],
)
