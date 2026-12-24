load("//bazel:build.bzl", "kwaque_cc_library")
load(
    "//bazel:test.bzl",
    "kwaque_cc_benchmark",
    "kwaque_cc_fuzz_test",
    "kwaque_cc_seastar_gtest",
)

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "fragmented_buffer",
    srcs = ["fragmented_buffer.cc"],
    hdrs = ["fragmented_buffer.h"],
    visibility = ["//visibility:public"],
    deps = [
        "//src/base",
        "//src/base:error",
        "@boost//:container",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fragmented_buffer_builder",
    srcs = ["fragmented_buffer_builder.cc"],
    hdrs = ["fragmented_buffer_builder.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":fragmented_buffer",
        "//src/base",
        "//src/base:error",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fragmented_buffer_parser",
    srcs = ["fragmented_buffer_parser.cc"],
    hdrs = ["fragmented_buffer_parser.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":fragmented_buffer",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_seastar_gtest(
    name = "fragmented_buffer_test",
    srcs = ["fragmented_buffer_test.cc"],
    memory = "192MiB",
    deps = [
        ":fragmented_buffer",
        ":fragmented_buffer_builder",
        ":fragmented_buffer_test_support",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_library(
    name = "fragmented_buffer_test_support",
    testonly = True,
    hdrs = ["fragmented_buffer_test_support.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        ":fragmented_buffer",
        "//src/base",
        "//src/base:error",
    ],
)

# Seastar defines SEASTAR_HEAPPROF for its own sources alone; the charge reads
# the flag that selects it.
config_setting(
    name = "heap_profiling",
    flag_values = {"@seastar//:heap_profiling": "true"},
)

kwaque_cc_library(
    name = "allocation_profile",
    hdrs = ["allocation_profile.h"],
    defines = select({
        ":heap_profiling": ["KWAQUE_HEAP_PROFILING"],
        "//conditions:default": [],
    }),
    visibility = ["//visibility:public"],
    deps = [
        "//src/base",
        # Says which allocator the build links.
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "fragmented_buffer_parser_test",
    srcs = ["fragmented_buffer_parser_test.cc"],
    memory = "192MiB",
    deps = [
        ":fragmented_buffer",
        ":fragmented_buffer_parser",
        "//src/base",
        "//src/base:error",
    ],
)

kwaque_cc_fuzz_test(
    name = "fragmented_buffer_fuzz",
    srcs = ["fragmented_buffer_fuzz.cc"],
    args = [
        "-max_len=4096",
        "-rss_limit_mb=1024",
    ],
    corpus = [
        "testdata/fragmented_buffer_fuzz_corpus/append_parse.bin",
        "testdata/fragmented_buffer_fuzz_corpus/empty.bin",
        "testdata/fragmented_buffer_fuzz_corpus/deep_marks_high_offsets.bin",
        "testdata/fragmented_buffer_fuzz_corpus/trim_share.bin",
    ],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":fragmented_buffer",
        ":fragmented_buffer_builder",
        ":fragmented_buffer_parser",
        "//src/base",
        "@seastar",
    ],
)

kwaque_cc_benchmark(
    name = "fragmented_buffer_bench",
    srcs = ["fragmented_buffer_bench.cc"],
    memory = "256MiB",
    deps = [
        ":fragmented_buffer",
        ":fragmented_buffer_builder",
        ":fragmented_buffer_parser",
        "//src/base",
        "//src/base:error",
        "@seastar",
    ],
)
