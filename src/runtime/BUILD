load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "first_failure",
    hdrs = ["first_failure.h"],
    visibility = ["//visibility:public"],
    deps = [":error"],
)

kwaque_cc_library(
    name = "error",
    srcs = ["error.cc"],
    hdrs = ["error.h"],
    visibility = ["//visibility:public"],
    deps = [
        "//src/base:error",
        "//src/base:fixed_text",
    ],
)

kwaque_cc_library(
    name = "time",
    hdrs = ["time.h"],
    visibility = ["//visibility:public"],
)

kwaque_cc_library(
    name = "gcra",
    hdrs = ["gcra.h"],
    visibility = ["//visibility:public"],
    deps = [":time"],
)

kwaque_cc_library(
    name = "timer",
    hdrs = ["timer.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "random",
    hdrs = ["random.h"],
    visibility = ["//visibility:public"],
    deps = [":error"],
)

kwaque_cc_library(
    name = "operation_statistics",
    hdrs = ["operation_statistics.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "operation_statistics_test_support",
    testonly = True,
    hdrs = ["operation_statistics_test_support.h"],
    visibility = ["//src/runtime/tests:__pkg__"],
    deps = [":operation_statistics"],
)

kwaque_cc_library(
    name = "file_position",
    hdrs = ["file_position.h"],
    visibility = [
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["//src/base"],
)

kwaque_cc_library(
    name = "file_error",
    hdrs = ["file_error.h"],
    visibility = ["//visibility:public"],
    deps = [":error"],
)

kwaque_cc_library(
    name = "file_error_internal",
    hdrs = ["file_error_internal.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/runtime/production:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation:__pkg__",
    ],
    deps = [":file_error"],
)

kwaque_cc_library(
    name = "file",
    srcs = ["file.cc"],
    hdrs = [
        "directory_cursor_internal.h",
        "file.h",
    ],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":file_error",
        ":file_error_internal",
        ":file_flight",
        ":file_position",
        ":first_failure",
        ":fragmented_buffer_internal",
        ":operation_statistics",
        ":shard_affinity",
        "//src/base",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "file_flight",
    hdrs = ["file_flight.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":operation_statistics",
        ":time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "stall_watch",
    hdrs = ["stall_watch.h"],
    visibility = ["//visibility:public"],
    deps = [":file_flight"],
)

kwaque_cc_library(
    name = "file_test_support",
    testonly = True,
    hdrs = ["file_test_support.h"],
    visibility = ["//src/runtime/tests:__pkg__"],
    deps = [":file"],
)

kwaque_cc_library(
    name = "fragmented_buffer_internal",
    hdrs = ["fragmented_buffer_internal.h"],
    visibility = [
        "//src/runtime:__pkg__",
        "//src/runtime/production:__pkg__",
        "//src/runtime/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "network",
    srcs = ["network.cc"],
    hdrs = ["network.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":shard_affinity",
        "//src/base",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "dns",
    srcs = ["dns.cc"],
    hdrs = ["dns.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":network",
        ":shard_affinity",
        ":time",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fault_api",
    hdrs = ["fault.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":file_error",
        ":time",
        "//src/base",
    ],
)

kwaque_cc_library(
    name = "fault",
    srcs = ["fault.cc"],
    visibility = ["//visibility:public"],
    deps = [":fault_api"],
)

kwaque_cc_library(
    name = "deadline_wheel",
    srcs = ["deadline_wheel.cc"],
    hdrs = ["deadline_wheel.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":shard_affinity",
        ":time",
        "//src/base:invariant",
    ],
)

kwaque_cc_library(
    name = "alarm",
    hdrs = ["alarm.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "abort_subscription",
    hdrs = ["abort_subscription.h"],
    visibility = ["//visibility:public"],
    deps = ["@seastar"],
)

kwaque_cc_library(
    name = "waiting",
    srcs = ["waiting.cc"],
    hdrs = ["waiting.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":abort_subscription",
        ":deadline_wheel",
        ":error",
        ":shard_affinity",
        ":time",
        "//src/base:invariant",
        "@boost//:intrusive",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "buggify",
    hdrs = ["buggify.h"],
    visibility = ["//visibility:public"],
    deps = ["//src/base:names"],
)

kwaque_cc_library(
    name = "marks",
    hdrs = ["marks.h"],
    visibility = ["//visibility:public"],
    deps = ["//src/base:names"],
)

kwaque_cc_library(
    name = "deadlines",
    hdrs = ["deadlines.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":alarm",
        ":deadline_wheel",
        ":shard_affinity",
        ":time",
        ":waiting",
        "//src/base:invariant",
    ],
)

kwaque_cc_library(
    name = "environment",
    srcs = ["environment.cc"],
    hdrs = ["environment.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":buggify",
        ":deadlines",
        ":dns",
        ":error",
        ":fault_api",
        ":file",
        ":marks",
        ":network",
        ":random",
        ":shard_affinity",
        ":time",
        ":timer",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shard_identity",
    hdrs = ["shard_identity.h"],
    visibility = ["//visibility:public"],
    deps = ["@seastar"],
)

kwaque_cc_library(
    name = "shard_affinity",
    srcs = ["shard_affinity.cc"],
    hdrs = ["shard_affinity.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":shard_identity",
        "//src/base:fixed_text",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shard_affinity_test_support",
    testonly = True,
    srcs = ["shard_affinity.cc"],
    hdrs = ["shard_affinity.h"],
    visibility = [
        "//src/resource:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation:__pkg__",
    ],
    deps = [
        ":shard_identity",
        "//src/base:fixed_text",
        "//src/base:invariant_test_support",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "cross_shard",
    srcs = ["cross_shard.cc"],
    hdrs = ["cross_shard.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":error",
        ":shard_affinity",
        "//src/base",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "task_scope",
    srcs = ["task_scope.cc"],
    hdrs = ["task_scope.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":abort_subscription",
        ":error",
        ":shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "sharded_service",
    hdrs = ["sharded_service.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":cross_shard",
        ":shard_affinity",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "stop_signal",
    srcs = ["stop_signal.cc"],
    hdrs = ["stop_signal.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":shard_affinity",
        "//src/base:invariant",
        "@seastar",
    ],
)
