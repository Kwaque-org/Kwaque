load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "objects",
    srcs = ["objects_group.cc"],
    hdrs = ["objects.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/codec:error",
        "//src/codec:format_registry",
        "//src/codec:integer",
        "//src/codec:wire",
        "//src/model:identity",
        "//src/model:metadata_group",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "commands",
    srcs = ["commands.cc"],
    hdrs = ["commands.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":objects",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/codec:error",
        "//src/codec:format_registry",
        "//src/codec:integer",
        "//src/codec:wire",
        "//src/model:identity",
        "//src/model:metadata_group",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "apply",
    srcs = ["apply.cc"],
    hdrs = ["apply.h"],
    visibility = ["//src/metadata/tests:__pkg__"],
    deps = [
        ":commands",
        ":objects",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "group_machine",
    srcs = ["group_machine.cc"],
    hdrs = ["group_machine.h"],
    implementation_deps = ["//src/raft:journal_error"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
    ],
    deps = [
        ":apply",
        ":commands",
        ":objects",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_format",
        "//src/raft:snapshot_pages",
        "//src/raft:snapshot_source",
        "//src/runtime:error",
        "//src/runtime:time",
        "@abseil-cpp//absl/container:btree",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "metrics",
    srcs = ["metrics.cc"],
    hdrs = ["metrics.h"],
    visibility = ["//src/broker:__pkg__"],
    deps = [
        "//src/base:metric_schema",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)
