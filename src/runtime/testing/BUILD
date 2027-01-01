load("//bazel:build.bzl", "kwaque_cc_binary", "kwaque_cc_library")
load("//bazel:test.bzl", "kwaque_cc_seastar_gtest", "kwaque_py_native_test")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "seastar_gtest_main",
    testonly = True,
    srcs = ["seastar_gtest_main.cc"],
    visibility = ["//visibility:public"],
    deps = [
        "@googletest//:gtest",
        "@seastar",
    ],
)

kwaque_cc_seastar_gtest(
    name = "seastar_gtest_main_test",
    srcs = ["seastar_gtest_main_test.cc"],
)

kwaque_cc_library(
    name = "seastar_fuzz",
    testonly = True,
    srcs = ["seastar_fuzz.cc"],
    hdrs = ["seastar_fuzz.h"],
    visibility = [
        "//src/codec/tests:__pkg__",
        "//src/compression/tests:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol/tests:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = [
        "@seastar",
        "@seastar//:testing",
    ],
)

kwaque_cc_library(
    name = "test_directory",
    testonly = True,
    hdrs = ["test_directory.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
)

kwaque_cc_binary(
    name = "seastar_fuzz_canary",
    testonly = True,
    srcs = ["seastar_fuzz_canary.cc"],
    deps = [
        ":seastar_fuzz",
        "@seastar",
        "@seastar//:testing",
    ],
)

kwaque_py_native_test(
    name = "seastar_fuzz_test",
    timeout = "moderate",
    srcs = ["seastar_fuzz_test.py"],
    args = ["$(rootpath :seastar_fuzz_canary)"],
    data = [":seastar_fuzz_canary"],
    main = "seastar_fuzz_test.py",
    tags = [
        "resources:cpu:1",
        "resources:memory:256",
    ],
)

kwaque_cc_library(
    name = "fuzz_verdict",
    testonly = True,
    hdrs = ["fuzz_verdict.h"],
    visibility = [
        "//src/metadata/tests:__pkg__",
        "//src/raft/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
)

kwaque_cc_library(
    name = "allocation_failures",
    testonly = True,
    hdrs = ["allocation_failures.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = ["@seastar"],
)

kwaque_cc_library(
    name = "control_progress",
    testonly = True,
    hdrs = ["control_progress.h"],
    visibility = [
        "//src/compression/tests:__pkg__",
        "//src/model/tests:__pkg__",
        "//src/protocol/tests:__pkg__",
    ],
    deps = ["@seastar"],
)

kwaque_cc_library(
    name = "reactor_tasks",
    testonly = True,
    hdrs = ["reactor_tasks.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/metadata/tests:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
        "//src/storage/tests:__pkg__",
    ],
    deps = ["@seastar"],
)
