load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "journal_types",
    srcs = ["journal_types.cc"],
    hdrs = ["journal_types.h"],
    visibility = [
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/codec:digest",
        "//src/model:identity",
    ],
)

kwaque_cc_library(
    name = "journal_wire",
    hdrs = ["journal_wire.h"],
    deps = [
        ":journal_types",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/model:identity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_format",
    srcs = [
        "journal_decode.cc",
        "journal_format.cc",
        "journal_internal.h",
    ],
    hdrs = ["journal_format.h"],
    implementation_deps = [
        ":journal_wire",
        "//src/base:invariant",
        "//src/codec:crc32c",
        "//src/codec:envelope",
        "//src/codec:format_registry",
        "//src/codec:xxh3",
        "//src/storage:format_internal",
        "//src/storage:format_size",
        "//src/storage:page_internal",
        "@protobuf//third_party/utf8_range",
    ],
    visibility = [
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":journal_types",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/model:identity",
        "//src/model:position",
        "//src/runtime:file_position",
        "//src/runtime:time",
        "//src/storage:format_context",
        "//src/storage:local_types",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "log_history",
    hdrs = ["log_history.h"],
    visibility = ["//src/raft/tests:__pkg__"],
    deps = [
        ":journal_types",
        "//src/base:invariant",
        "@boost//:intrusive",
    ],
)

kwaque_cc_library(
    name = "group_log",
    srcs = ["group_log.cc"],
    hdrs = ["group_log.h"],
    implementation_deps = [
        "//src/base:error",
        "//src/base:invariant",
    ],
    visibility = [
        "//src/broker:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":journal_format",
        ":journal_types",
        ":log_history",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/runtime:error",
        "//src/runtime:file_position",
        "@boost//:intrusive",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_room",
    hdrs = ["journal_room.h"],
    visibility = ["//src/raft/tests:__pkg__"],
    deps = ["//src/base"],
)

kwaque_cc_library(
    name = "journal_files",
    srcs = ["journal_files.cc"],
    hdrs = ["journal_files.h"],
    implementation_deps = ["//src/base:invariant"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":group_log",
        ":journal_format",
        ":journal_types",
        "//src/base",
        "//src/codec:digest",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_position",
        "//src/storage:local_types",
    ],
)

kwaque_cc_library(
    name = "record_read",
    srcs = ["record_read.cc"],
    hdrs = ["record_read.h"],
    implementation_deps = [
        "//src/base:error",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:integer",
    ],
    deps = [
        ":group_log",
        ":journal_format",
        ":journal_types",
        "//src/base",
        "//src/codec:cooperative",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_recovery",
    srcs = ["journal_recovery.cc"],
    hdrs = [
        "journal_directory.h",
        "journal_recovery.h",
    ],
    implementation_deps = [
        ":record_read",
        "//src/base:invariant",
        "//src/bytes:allocation_profile",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/storage:page_internal",
        "//src/storage:scan_reader",
    ],
    visibility = [
        "//src/broker:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":group_log",
        ":journal_files",
        ":journal_format",
        ":journal_types",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:file_position",
        "//src/runtime:first_failure",
        "//src/storage:device_latch",
        "//src/storage:device_placement",
        "//src/storage:local_paths",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "//src/storage:zero_fill",
        "//src/storage:zeroed_file",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal",
    srcs = [
        "journal.cc",
        "journal_batch.cc",
    ],
    hdrs = [
        "journal.h",
        "journal_batch.h",
    ],
    implementation_deps = [
        ":journal_recovery",
        "//src/base:error",
        "//src/base:invariant",
        "//src/codec:limits",
        "//src/storage:local_paths",
        "//src/storage:local_publication",
    ],
    visibility = [
        "//src/broker:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":group_log",
        ":journal_files",
        ":journal_format",
        ":journal_room",
        ":journal_types",
        ":record_read",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:cooperative",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/runtime:waiting",
        "//src/storage:device_latch",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "//src/storage:zero_fill",
        "@boost//:intrusive",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "single_voter",
    hdrs = ["single_voter.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":group_log",
        ":journal",
        ":journal_format",
        ":journal_recovery",
        ":journal_types",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/runtime:waiting",
        "@boost//:intrusive",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "snapshot_format",
    srcs = ["snapshot_format.cc"],
    hdrs = ["snapshot_format.h"],
    implementation_deps = [
        ":journal_wire",
        "//src/base:invariant",
        "//src/codec:envelope",
        "//src/codec:error",
        "//src/codec:format_registry",
        "//src/codec:limits",
        "//src/storage:format_context",
        "//src/storage:format_internal",
        "//src/storage:format_size",
        "//src/storage:page_internal",
    ],
    visibility = ["//src/raft/tests:__pkg__"],
    deps = [
        ":journal_types",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:integer",
        "@seastar",
    ],
)
