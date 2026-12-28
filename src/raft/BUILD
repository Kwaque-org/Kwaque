load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "journal_types",
    srcs = ["journal_types.cc"],
    hdrs = ["journal_types.h"],
    visibility = ["//src/raft/tests:__pkg__"],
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
    visibility = ["//src/raft/tests:__pkg__"],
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
