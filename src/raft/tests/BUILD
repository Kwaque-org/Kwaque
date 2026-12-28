load("//bazel:build.bzl", "kwaque_cc_library")
load("//bazel:test.bzl", "kwaque_cc_fuzz_test", "kwaque_cc_seastar_gtest", "kwaque_cc_test")
load("//src/codec/tests:allocation_observer.bzl", "ALLOCATION_OBSERVER_LINKOPTS")

package(default_visibility = ["//visibility:private"])

filegroup(
    name = "journal_fixture_data",
    srcs = glob(["testdata/journal/*.hex"]) + ["testdata/journal/manifest.json"],
    visibility = [
        "//src/metadata/tests:__pkg__",
        "//tools:__pkg__",
    ],
)

kwaque_cc_library(
    name = "journal_fixture",
    testonly = True,
    hdrs = ["journal_fixture.h"],
    deps = [
        "//src/base",
        "//src/codec:digest",
        "//src/codec/tests:format_fixture",
        "//src/model:identity",
        "//src/raft:journal_format",
        "//src/raft:journal_types",
        "//src/raft:snapshot_format",
        "//src/runtime:file_position",
        "//src/runtime:time",
        "//src/storage:local_types",
        "//src/storage/tests:storage_test_support",
    ],
)

kwaque_cc_seastar_gtest(
    name = "journal_format_test",
    timeout = "moderate",
    srcs = ["journal_format_test.cc"],
    data = [":journal_fixture_data"],
    memory = "256MiB",
    deps = [
        ":journal_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:envelope",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/model:identity",
        "//src/raft:journal_format",
        "//src/raft:journal_types",
        "//src/runtime:file_position",
        "//src/storage:local_types",
        "//src/storage/tests:storage_test_support",
    ],
)

kwaque_cc_test(
    name = "journal_types_test",
    srcs = ["journal_types_test.cc"],
    deps = [
        "//src/base",
        "//src/codec:digest",
        "//src/model:identity",
        "//src/raft:journal_types",
    ],
)

kwaque_cc_test(
    name = "log_history_test",
    srcs = ["log_history_test.cc"],
    deps = [
        "//src/raft:journal_room",
        "//src/raft:journal_types",
        "//src/raft:log_history",
    ],
)

kwaque_cc_test(
    name = "group_log_test",
    srcs = ["group_log_test.cc"],
    deps = [
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/codec:digest",
        "//src/model:identity",
        "//src/raft:group_log",
        "//src/raft:journal_format",
        "//src/raft:journal_types",
        "//src/raft:log_history",
        "//src/runtime:file_position",
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "snapshot_format_test",
    timeout = "moderate",
    srcs = ["snapshot_format_test.cc"],
    data = [":journal_fixture_data"],
    memory = "256MiB",
    deps = [
        ":journal_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:limits",
        "//src/codec:xxh3",
        "//src/raft:journal_types",
        "//src/raft:snapshot_format",
        "//src/storage/tests:storage_test_support",
    ],
)

# Read from the allocator, so in a process of its own.
kwaque_cc_seastar_gtest(
    name = "journal_allocation_test",
    srcs = ["journal_allocation_test.cc"],
    linkopts = ALLOCATION_OBSERVER_LINKOPTS,
    # The wrapped allocator calls resolve only in one static link.
    linkstatic = True,
    memory = "256MiB",
    deps = [
        ":journal_fixture",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/codec/tests:allocation_observer",
        "//src/raft:journal_format",
        "//src/raft:journal_types",
        "//src/runtime:file_position",
        "//src/storage/tests:storage_test_support",
    ],
)

# The calls of a history alone, which every driver of one reads.
kwaque_cc_library(
    name = "journal_history",
    testonly = True,
    hdrs = ["journal_history.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
)

kwaque_cc_library(
    name = "journal_machine",
    testonly = True,
    hdrs = ["journal_machine.h"],
    visibility = [
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":journal_contract",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_format",
        "//src/raft:snapshot_pages",
        "//src/raft:snapshot_source",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_contract",
    testonly = True,
    hdrs = [
        "journal_contract.h",
        "journal_harness.h",
        "log_model.h",
    ],
    visibility = [
        "//src/broker:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/codec:xxh3",
        "//src/model:identity",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:snapshot_format",
        "//src/raft:snapshot_pages",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_position",
        "//src/runtime:first_failure",
        "//src/runtime:time",
        "//src/storage:device_latch",
        "//src/storage:local_paths",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "//src/storage:zero_fill",
        "@boost//:test.so",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "metadata_journal_fuzz_cases",
    testonly = True,
    srcs = ["metadata_journal_fuzz_cases.cc"],
    hdrs = ["metadata_journal_fuzz_cases.h"],
    deps = [
        ":journal_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/bytes:fragmented_buffer_parser",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/codec:envelope",
        "//src/codec:error",
        "//src/codec:integer",
        "//src/codec:limits",
        "//src/codec:xxh3",
        "//src/raft:journal_format",
        "//src/raft:journal_types",
        "//src/raft:snapshot_format",
        "//src/runtime:file_position",
        "//src/runtime/testing:fuzz_verdict",
        "//src/storage/tests:storage_test_support",
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "metadata_journal_fuzz_cases_test",
    timeout = "long",
    srcs = ["metadata_journal_fuzz_cases_test.cc"],
    data = [":journal_fixture_data"] + glob(["testdata/metadata_journal_fuzz_corpus/*.bin"]),
    memory = "256MiB",
    deps = [
        ":journal_fixture",
        ":metadata_journal_fuzz_cases",
    ],
)

kwaque_cc_fuzz_test(
    name = "metadata_journal_fuzz",
    srcs = ["metadata_journal_fuzz.cc"],
    args = [
        "-max_len=16384",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/metadata_journal_fuzz_corpus/*.bin"]),
    data = [":journal_fixture_data"],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":metadata_journal_fuzz_cases",
        "//src/runtime/testing:seastar_fuzz",
    ],
)
