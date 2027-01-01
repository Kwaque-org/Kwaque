load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "crc32c",
    hdrs = ["crc32c.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/codec/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["@abseil-cpp//absl/crc:crc32c"],
)

kwaque_cc_library(
    name = "digest",
    hdrs = ["digest.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
)

kwaque_cc_library(
    name = "error",
    hdrs = ["error.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["//src/base:error"],
)

kwaque_cc_library(
    name = "integer",
    srcs = [
        "integer.cc",
        "staging.cc",
    ],
    hdrs = [
        "integer.h",
        "staging.h",
        "transaction.h",
    ],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":error",
        ":limits",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "limits",
    srcs = ["limits.cc"],
    hdrs = ["limits.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "sha256",
    srcs = ["sha256.cc"],
    hdrs = ["sha256.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = ["@openssl"],
)

kwaque_cc_library(
    name = "cooperative",
    srcs = ["cooperative.cc"],
    hdrs = ["cooperative.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":error",
        ":limits",
        "//src/base",
        "//src/base:invariant",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "crc32c_cooperative",
    srcs = ["crc32c_cooperative.cc"],
    hdrs = ["crc32c_cooperative.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":cooperative",
        ":crc32c",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "wire",
    hdrs = ["wire.h"],
    visibility = [
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/raft:__pkg__",
    ],
    deps = [
        ":digest",
        ":error",
        ":integer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "xxh3",
    srcs = ["xxh3.cc"],
    hdrs = ["xxh3.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":digest",
        "//src/base:invariant",
        "@xxhash",
    ],
)

# Compiles XXH3's short-input path into the including unit. Include it only
# from source files that include no other xxHash header.
kwaque_cc_library(
    name = "xxh3_64_inline",
    hdrs = ["xxh3_64_inline.h"],
    visibility = ["//src/codec/tests:__pkg__"],
    deps = [
        ":xxh3",
        "@xxhash",
    ],
)

kwaque_cc_library(
    name = "xxh3_cooperative",
    srcs = ["xxh3_cooperative.cc"],
    hdrs = ["xxh3_cooperative.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":cooperative",
        ":xxh3",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "buffer_cost_internal",
    hdrs = ["buffer_cost_internal.h"],
    visibility = ["//src/protocol:__pkg__"],
    deps = [
        ":cooperative",
        ":error",
        ":integer",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "staging_cooperative",
    srcs = ["staging_cooperative.cc"],
    hdrs = ["staging_cooperative.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":buffer_cost_internal",
        ":cooperative",
        ":error",
        ":integer",
        ":limits",
        "//src/base",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "collection",
    hdrs = ["collection.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":cooperative",
        ":error",
        ":integer",
        ":limits",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "format_registry",
    hdrs = ["format_registry.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/metadata:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [":error"],
)

kwaque_cc_library(
    name = "framing_internal",
    srcs = [
        "framing_internal.cc",
        "header_integrity.cc",
    ],
    hdrs = [
        "framing_internal.h",
        "header_integrity.h",
    ],
    visibility = ["//src/protocol:__pkg__"],
    deps = [
        ":cooperative",
        ":crc32c",
        ":error",
        ":integer",
        ":limits",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "envelope",
    srcs = [
        "envelope.cc",
        "envelope_decode.cc",
        "envelope_encode.cc",
        "envelope_integrity.cc",
        "header_extensions.cc",
    ],
    hdrs = [
        "envelope.h",
        "envelope_decode.h",
        "envelope_encode.h",
        "envelope_integrity.h",
        "header_extensions.h",
    ],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/model:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":buffer_cost_internal",
        ":cooperative",
        ":crc32c",
        ":crc32c_cooperative",
        ":error",
        ":format_registry",
        ":framing_internal",
        ":integer",
        ":limits",
        ":staging_cooperative",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_parser",
        "@seastar",
    ],
)
