load("//bazel:build.bzl", "kwaque_cc_library")

package(default_visibility = ["//visibility:private"])

# Minting stays apart from :identity, which must keep no compiled
# dependency. The entropy source is a template parameter, so the model takes
# no runtime service.
kwaque_cc_library(
    name = "identity_mint",
    hdrs = ["identity_mint.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":identity",
        ":vnode",
        "//src/base:invariant",
        "@seastar",
    ],
)

# Every package that answers or reads an outcome shares these codes, so the
# header keeps no dependency.
kwaque_cc_library(
    name = "outcome",
    hdrs = ["outcome.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["//src/base:names"],
)

kwaque_cc_library(
    name = "metadata_group",
    hdrs = ["metadata_group.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = ["//src/base"],
)

kwaque_cc_library(
    name = "identity",
    hdrs = ["identity.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
        "@boost//:uuid_value",
    ],
)

kwaque_cc_library(
    name = "epoch",
    hdrs = ["epoch.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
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
    name = "transport_identity",
    hdrs = ["transport_identity.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
    ],
)

kwaque_cc_library(
    name = "batch_identity",
    hdrs = ["batch_identity.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":epoch",
        ":identity",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "position",
    hdrs = ["position.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":epoch",
        ":identity",
        "//src/base",
        "//src/base:error",
        "//src/runtime:file_position",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "keyspace",
    srcs = ["keyspace.cc"],
    hdrs = ["keyspace.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "segment_state",
    hdrs = ["segment_state.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "topic_policy",
    srcs = ["topic_policy.cc"],
    hdrs = ["topic_policy.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/runtime:time",
        "@abseil-cpp//absl/functional:function_ref",
    ],
)

kwaque_cc_library(
    name = "topic_name",
    srcs = ["topic_name.cc"],
    hdrs = ["topic_name.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":identity",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "vnode",
    srcs = ["vnode.cc"],
    hdrs = ["vnode.h"],
    implementation_deps = ["//src/codec:xxh3"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":identity",
        ":metadata_group",
        ":topic_name",
    ],
)

kwaque_cc_library(
    name = "topic_state",
    hdrs = ["topic_state.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
)

kwaque_cc_library(
    name = "served_time",
    hdrs = ["served_time.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["//src/runtime:time"],
)

kwaque_cc_library(
    name = "producer_record",
    hdrs = ["producer_record.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
    ],
    deps = [
        ":epoch",
        ":identity",
        ":served_time",
    ],
)

kwaque_cc_library(
    name = "range_descriptor",
    srcs = ["range_descriptor.cc"],
    hdrs = ["range_descriptor.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/range:__pkg__",
        "//src/range/tests:__pkg__",
    ],
    deps = [
        ":epoch",
        ":identity",
        ":keyspace",
        ":position",
        ":served_time",
        ":topic_state",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "batch_context",
    hdrs = ["batch_context.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":batch_identity",
        ":position",
        "//src/base",
        "//src/base:error",
        "//src/codec:limits",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "record",
    hdrs = ["record.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":position",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
    ],
)

kwaque_cc_library(
    name = "record_codec",
    srcs = [
        "record_codec.cc",
        "record_decode.cc",
        "record_encode.cc",
        "record_scan.cc",
    ],
    hdrs = [
        "record_codec.h",
        "record_encode.h",
        "record_scan.h",
    ],
    implementation_deps = [
        "//src/base:invariant",
    ],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":position",
        ":record",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "batch_wire",
    hdrs = ["batch_wire.h"],
    visibility = ["//src/model/tests:__pkg__"],
    deps = [
        ":batch_context",
        "//src/codec:integer",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "batch",
    hdrs = ["batch.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":batch_context",
        ":batch_identity",
        ":position",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/codec:digest",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "fingerprint",
    srcs = [
        "checkpoint_fingerprint.cc",
        "fingerprint.cc",
    ],
    hdrs = ["fingerprint.h"],
    implementation_deps = [
        ":batch_wire",
        ":checkpoint_wire",
    ],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":batch_context",
        ":checkpoint",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:xxh3",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "batch_staging",
    srcs = ["batch_staging.cc"],
    hdrs = ["batch_staging.h"],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:error",
        "//src/codec:limits",
    ],
)

kwaque_cc_library(
    name = "batch_builder",
    srcs = [
        "batch_builder.cc",
        "batch_rewrite.cc",
    ],
    hdrs = [
        "batch_builder.h",
        "batch_rewrite.h",
    ],
    implementation_deps = [
        ":batch_context",
        ":batch_staging",
        ":fingerprint",
        ":position",
        ":record_codec",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_parser",
    ],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":batch",
        ":batch_identity",
        ":record",
        "//src/base",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:cooperative",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "batch_codec",
    srcs = [
        "batch_codec.cc",
        "batch_decode.cc",
        "batch_envelope.cc",
    ],
    hdrs = [
        "batch_codec.h",
        "batch_decode_body.h",
        "batch_envelope.h",
    ],
    implementation_deps = [
        ":batch_context",
        ":batch_identity",
        ":batch_wire",
        ":epoch",
        ":fingerprint",
        ":identity",
        ":position",
        ":record_codec",
        "//src/base:error",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:crc32c",
        "//src/codec:staging_cooperative",
        "//src/runtime:time",
    ],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":batch",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/codec:cooperative",
        "//src/codec:envelope",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/compression",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "checkpoint",
    hdrs = ["checkpoint.h"],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
    ],
    deps = [
        ":identity",
        ":position",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "checkpoint_wire",
    hdrs = ["checkpoint_wire.h"],
    deps = [
        ":checkpoint",
        ":identity",
        "//src/base",
        "//src/base:error",
        "//src/codec:envelope",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "checkpoint_codec",
    srcs = [
        "checkpoint_codec.cc",
        "checkpoint_encode.cc",
    ],
    hdrs = ["checkpoint_codec.h"],
    implementation_deps = [
        ":fingerprint",
        "//src/base:invariant",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:collection",
        "//src/codec:envelope",
        "//src/codec:format_registry",
    ],
    visibility = [
        "//src/model/tests:__pkg__",
        "//src/protocol:__pkg__",
        "//src/protocol/tests:__pkg__",
    ],
    deps = [
        ":checkpoint",
        ":checkpoint_wire",
        ":identity",
        ":position",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "@seastar",
    ],
)
