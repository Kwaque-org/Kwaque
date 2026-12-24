load("@protobuf//:protobuf_version.bzl", "PROTOC_VERSION")
load("//bazel:build.bzl", "kwaque_cc_library")
load("//bazel:stamp_template.bzl", "stamp_template")
load("//bazel:test.bzl", "kwaque_cc_test")
load("//bazel:versions.bzl", "KWAQUE_VERSION", "SEASTAR_REVISION")

package(default_visibility = ["//visibility:private"])

kwaque_cc_library(
    name = "error",
    srcs = ["error.cc"],
    hdrs = ["error.h"],
    visibility = ["//visibility:public"],
)

kwaque_cc_library(
    name = "invariant",
    srcs = ["invariant.cc"],
    hdrs = ["invariant.h"],
    defines = select({
        "//bazel:optimized_build": ["KWAQUE_ENABLE_DEBUG_ASSERTIONS=0"],
        "//conditions:default": ["KWAQUE_ENABLE_DEBUG_ASSERTIONS=1"],
    }),
    local_defines = ["KWAQUE_INVARIANT_TEST_OBSERVER=0"],
    visibility = ["//visibility:public"],
    deps = [
        ":base",
        ":fixed_text",
    ],
)

kwaque_cc_library(
    name = "invariant_test_support",
    testonly = True,
    srcs = ["invariant.cc"],
    hdrs = [
        "invariant.h",
        "invariant_test_observer.h",
    ],
    defines = select({
        "//bazel:optimized_build": ["KWAQUE_ENABLE_DEBUG_ASSERTIONS=0"],
        "//conditions:default": ["KWAQUE_ENABLE_DEBUG_ASSERTIONS=1"],
    }),
    local_defines = ["KWAQUE_INVARIANT_TEST_OBSERVER=1"],
    visibility = [
        "//src/resource:__pkg__",
        "//src/resource/tests:__pkg__",
        "//src/runtime:__pkg__",
        "//src/runtime/tests:__pkg__",
        "//src/simulation:__pkg__",
        "//src/simulation/tests:__pkg__",
    ],
    deps = [
        ":base",
        ":fixed_text",
    ],
)

kwaque_cc_library(
    name = "base",
    hdrs = [
        "allocation.h",
        "result.h",
        "units.h",
    ],
    visibility = ["//visibility:public"],
    deps = [":error"],
)

kwaque_cc_library(
    name = "fixed_text",
    hdrs = ["fixed_text.h"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/runtime:__pkg__",
        "//src/storage:__pkg__",
    ],
)

kwaque_cc_library(
    name = "names",
    hdrs = ["names.h"],
    visibility = ["//visibility:public"],
)

kwaque_cc_library(
    name = "readiness",
    hdrs = ["readiness.h"],
    visibility = ["//visibility:public"],
)

kwaque_cc_library(
    name = "metric_schema",
    srcs = ["metric_schema.cc"],
    hdrs = ["metric_schema.h"],
    visibility = ["//visibility:public"],
    deps = [":names"],
)

stamp_template(
    name = "build_stamp",
    out = "build_stamp.h",
    defaults = "build_info.defaults",
    stamp = select({
        "//bazel:stamped": True,
        "//conditions:default": False,
    }),
    template = "build_stamp.h.in",
)

kwaque_cc_library(
    name = "build_info",
    srcs = [
        "build_info.cc",
        ":build_stamp",
    ],
    hdrs = ["build_info.h"],
    local_defines = [
        "KWAQUE_PROTOBUF_VERSION=\\\"{}\\\"".format(PROTOC_VERSION),
        "KWAQUE_SEASTAR_VERSION=\\\"{}\\\"".format(SEASTAR_REVISION),
        "KWAQUE_VERSION=\\\"{}\\\"".format(KWAQUE_VERSION),
    ] + select({
        # The compilation mode, not a release claim; stamping is separate.
        "//bazel:debug_build": ["KWAQUE_BUILD_MODE=\\\"dbg\\\""],
        "//bazel:optimized_build": ["KWAQUE_BUILD_MODE=\\\"opt\\\""],
        "//conditions:default": ["KWAQUE_BUILD_MODE=\\\"fastbuild\\\""],
    }) + select({
        "//bazel:stamped": ["KWAQUE_BUILD_STAMPED=1"],
        "//conditions:default": ["KWAQUE_BUILD_STAMPED=0"],
    }),
    visibility = ["//visibility:public"],
)

kwaque_cc_library(
    name = "logging",
    srcs = ["logging.cc"],
    hdrs = ["logging.h"],
    # Seastar links statically, so its logger registry belongs to the
    # executable. In a dynamically linked test a logger in a shared library
    # would be constructed before the executable's statics and destroyed after
    # the registry it unregisters from.
    linkstatic = True,
    visibility = ["//visibility:public"],
    deps = ["@seastar"],
)

kwaque_cc_test(
    name = "base_test",
    srcs = ["base_test.cc"],
    deps = [
        ":base",
        ":error",
    ],
)

kwaque_cc_test(
    name = "fixed_text_test",
    srcs = ["fixed_text_test.cc"],
    deps = [":fixed_text"],
)

kwaque_cc_test(
    name = "metric_schema_test",
    srcs = ["metric_schema_test.cc"],
    deps = [":metric_schema"],
)

kwaque_cc_test(
    name = "error_test",
    srcs = ["error_test.cc"],
    deps = [":error"],
)

kwaque_cc_test(
    name = "invariant_test",
    srcs = ["invariant_test.cc"],
    deps = [":invariant"],
)

kwaque_cc_test(
    name = "invariant_observer_test",
    srcs = ["invariant_observer_test.cc"],
    deps = [":invariant_test_support"],
)

kwaque_cc_test(
    name = "build_info_test",
    srcs = ["build_info_test.cc"],
    deps = [":build_info"],
)

kwaque_cc_library(
    name = "visibility_test_private_library",
    testonly = True,
    tags = ["manual"],
)
