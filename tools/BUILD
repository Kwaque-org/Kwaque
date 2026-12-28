load("@rules_python//python:defs.bzl", "py_binary", "py_library", "py_test")

package(default_visibility = ["//visibility:private"])

py_binary(
    name = "verify_format_fixtures",
    srcs = ["verify_format_fixtures.py"],
    data = [
        "//src/codec/tests:format_fixture_data",
        "//src/raft/tests:journal_fixture_data",
    ],
    main = "verify_format_fixtures.py",
    visibility = ["//visibility:public"],
)

py_test(
    name = "verify_format_fixtures_test",
    size = "small",
    srcs = [
        "verify_format_fixtures.py",
        "verify_format_fixtures_test.py",
    ],
    data = [
        "//src/codec/tests:format_fixture_data",
        "//src/raft/tests:journal_fixture_data",
    ],
    main = "verify_format_fixtures_test.py",
)

py_test(
    name = "ci_changes_test",
    size = "small",
    srcs = [
        "ci_changes.py",
        "ci_changes_test.py",
    ],
    main = "ci_changes_test.py",
)

py_binary(
    name = "compare_benchmarks",
    srcs = ["compare_benchmarks.py"],
    main = "compare_benchmarks.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_library(
    name = "compare_benchmarks_lib",
    srcs = ["compare_benchmarks.py"],
)

py_test(
    name = "compare_benchmarks_test",
    size = "small",
    srcs = ["compare_benchmarks_test.py"],
    main = "compare_benchmarks_test.py",
    deps = [":compare_benchmarks_lib"],
)

py_test(
    name = "check_ci_coverage_test",
    size = "small",
    srcs = ["check_ci_coverage_test.py"],
    args = [
        "$(rootpath //:ci_workflow)",
        "$(rootpath //:fuzz_workflow)",
        "$(rootpath //:bazel_config)",
        "$(rootpath //:ci_setup)",
    ],
    data = [
        "//:bazel_config",
        "//:ci_retention",
        "//:ci_setup",
        "//:ci_workflow",
        "//:fuzz_workflow",
        "//:nightly_workflow",
        "//:reactor_backend_workflow",
        "//:release_workflow",
    ],
    main = "check_ci_coverage_test.py",
)

py_binary(
    name = "buildifier_check",
    srcs = ["run_buildifier.py"],
    args = [
        "--tool=$(rlocationpath @buildifier_prebuilt//:buildifier)",
        "--mode=diff",
    ],
    data = ["@buildifier_prebuilt//:buildifier"],
    main = "run_buildifier.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_binary(
    name = "buildifier_fix",
    srcs = ["run_buildifier.py"],
    args = [
        "--tool=$(rlocationpath @buildifier_prebuilt//:buildifier)",
        "--mode=fix",
    ],
    data = ["@buildifier_prebuilt//:buildifier"],
    main = "run_buildifier.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_bazel_package_cycles",
    srcs = ["check_bazel_package_cycles.py"],
    main = "check_bazel_package_cycles.py",
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_package_licenses",
    srcs = ["check_package_licenses.py"],
    main = "check_package_licenses.py",
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_generated_artifacts",
    srcs = ["check_generated_artifacts.py"],
    main = "check_generated_artifacts.py",
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_dependency_inventory",
    srcs = ["check_dependency_inventory.py"],
    main = "check_dependency_inventory.py",
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_cross_shard_usage",
    srcs = ["check_cross_shard_usage.py"],
    main = "check_cross_shard_usage.py",
    visibility = ["//visibility:public"],
)

py_binary(
    name = "check_abort_subscriptions",
    srcs = ["check_abort_subscriptions.py"],
    main = "check_abort_subscriptions.py",
    visibility = ["//visibility:public"],
    deps = [":cross_shard_usage_lib"],
)

py_library(
    name = "abort_subscriptions_lib",
    srcs = ["check_abort_subscriptions.py"],
    deps = [":cross_shard_usage_lib"],
)

py_binary(
    name = "check_runtime_boundaries",
    srcs = ["check_runtime_boundaries.py"],
    main = "check_runtime_boundaries.py",
    visibility = ["//visibility:public"],
    deps = [":cross_shard_usage_lib"],
)

py_binary(
    name = "check_determinism",
    srcs = ["check_determinism.py"],
    main = "check_determinism.py",
    visibility = ["//visibility:public"],
    deps = [":cross_shard_usage_lib"],
)

py_library(
    name = "determinism_lib",
    srcs = ["check_determinism.py"],
    deps = [":cross_shard_usage_lib"],
)

py_binary(
    name = "check_package_edges",
    srcs = ["check_package_edges.py"],
    main = "check_package_edges.py",
    visibility = ["//visibility:public"],
    deps = [
        ":determinism_lib",
        ":package_cycles_lib",
    ],
)

py_library(
    name = "package_edges_lib",
    srcs = ["check_package_edges.py"],
    deps = [
        ":determinism_lib",
        ":package_cycles_lib",
    ],
)

py_library(
    name = "package_cycles_lib",
    srcs = ["check_bazel_package_cycles.py"],
)

py_test(
    name = "check_package_edges_test",
    size = "small",
    srcs = ["check_package_edges_test.py"],
    main = "check_package_edges_test.py",
    deps = [":package_edges_lib"],
)

py_test(
    name = "check_determinism_test",
    size = "small",
    srcs = ["check_determinism_test.py"],
    main = "check_determinism_test.py",
    deps = [":determinism_lib"],
)

py_library(
    name = "cross_shard_usage_lib",
    srcs = ["check_cross_shard_usage.py"],
)

py_library(
    name = "dependency_inventory_lib",
    srcs = ["check_dependency_inventory.py"],
)

py_binary(
    name = "compile_commands",
    srcs = ["compilation_database.py"],
    main = "compilation_database.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
    deps = [":clang_tidy_lib"],
)

py_library(
    name = "compilation_database_lib",
    srcs = ["compilation_database.py"],
    deps = [":clang_tidy_lib"],
)

py_binary(
    name = "format_cpp_all",
    srcs = ["cpp_format.py"],
    args = [
        "--tool=$(rlocationpath @current_llvm_toolchain_llvm//:clang-format)",
        "--scope=all",
    ],
    data = ["@current_llvm_toolchain_llvm//:clang-format"],
    main = "cpp_format.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_binary(
    name = "format_cpp_changed",
    srcs = ["cpp_format.py"],
    args = [
        "--tool=$(rlocationpath @current_llvm_toolchain_llvm//:clang-format)",
        "--scope=changed",
    ],
    data = ["@current_llvm_toolchain_llvm//:clang-format"],
    main = "cpp_format.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_binary(
    name = "clang_tidy",
    srcs = ["run_clang_tidy.py"],
    args = [
        "--tool=$(rlocationpath @current_llvm_toolchain_llvm//:clang-tidy)",
        "--runner=$(rlocationpath @current_llvm_toolchain_llvm//:bin/run-clang-tidy)",
        "--config=.clang-tidy",
    ],
    data = [
        "//:.clang-tidy",
        "//:.clang-tidy-strict",
        "@current_llvm_toolchain_llvm//:bin/run-clang-tidy",
        "@current_llvm_toolchain_llvm//:clang-tidy",
    ],
    main = "run_clang_tidy.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_binary(
    name = "clang_tidy_strict",
    srcs = ["run_clang_tidy.py"],
    args = [
        "--tool=$(rlocationpath @current_llvm_toolchain_llvm//:clang-tidy)",
        "--runner=$(rlocationpath @current_llvm_toolchain_llvm//:bin/run-clang-tidy)",
        "--config=.clang-tidy-strict",
        "--production-only",
    ],
    data = [
        "//:.clang-tidy-strict",
        "@current_llvm_toolchain_llvm//:bin/run-clang-tidy",
        "@current_llvm_toolchain_llvm//:clang-tidy",
    ],
    main = "run_clang_tidy.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_test(
    name = "check_bazel_package_cycles_test",
    size = "small",
    srcs = [
        "check_bazel_package_cycles.py",
        "check_bazel_package_cycles_test.py",
    ],
    main = "check_bazel_package_cycles_test.py",
)

py_test(
    name = "check_dependency_inventory_test",
    size = "small",
    srcs = ["check_dependency_inventory_test.py"],
    main = "check_dependency_inventory_test.py",
    deps = [":dependency_inventory_lib"],
)

py_library(
    name = "release_seams_lib",
    srcs = ["check_release_seams.py"],
    visibility = ["//bazel/packaging:__pkg__"],
    deps = ["//bazel:native_test_environment"],
)

py_test(
    name = "check_release_seams_test",
    size = "small",
    srcs = ["check_release_seams_test.py"],
    main = "check_release_seams_test.py",
    deps = [":release_seams_lib"],
)

py_test(
    name = "check_cross_shard_usage_test",
    size = "small",
    srcs = ["check_cross_shard_usage_test.py"],
    main = "check_cross_shard_usage_test.py",
    deps = [":cross_shard_usage_lib"],
)

py_test(
    name = "check_abort_subscriptions_test",
    size = "small",
    srcs = ["check_abort_subscriptions_test.py"],
    main = "check_abort_subscriptions_test.py",
    deps = [":abort_subscriptions_lib"],
)

py_test(
    name = "check_runtime_boundaries_test",
    size = "small",
    srcs = ["check_runtime_boundaries_test.py"],
    main = "check_runtime_boundaries_test.py",
    deps = [
        ":cross_shard_usage_lib",
        ":runtime_boundaries_lib",
    ],
)

py_library(
    name = "runtime_boundaries_lib",
    srcs = ["check_runtime_boundaries.py"],
    deps = [":cross_shard_usage_lib"],
)

py_test(
    name = "compilation_database_test",
    size = "small",
    srcs = ["compilation_database_test.py"],
    main = "compilation_database_test.py",
    deps = [":compilation_database_lib"],
)

py_library(
    name = "clang_tidy_lib",
    srcs = ["run_clang_tidy.py"],
)

py_test(
    name = "run_clang_tidy_test",
    size = "small",
    srcs = ["run_clang_tidy_test.py"],
    data = [
        "//:.clang-tidy",
        "//:.clang-tidy-strict",
        "@current_llvm_toolchain_llvm//:bin/run-clang-tidy",
        "@current_llvm_toolchain_llvm//:clang-tidy",
    ],
    env = {
        "KWAQUE_TEST_CLANG_TIDY": "$(rlocationpath @current_llvm_toolchain_llvm//:clang-tidy)",
        "KWAQUE_TEST_TIDY_RUNNER": "$(rlocationpath @current_llvm_toolchain_llvm//:bin/run-clang-tidy)",
    },
    main = "run_clang_tidy_test.py",
    deps = [":clang_tidy_lib"],
)

py_test(
    name = "check_package_licenses_test",
    size = "small",
    srcs = [
        "check_package_licenses.py",
        "check_package_licenses_test.py",
    ],
    main = "check_package_licenses_test.py",
)

py_test(
    name = "check_generated_artifacts_test",
    size = "small",
    srcs = [
        "check_generated_artifacts.py",
        "check_generated_artifacts_test.py",
    ],
    main = "check_generated_artifacts_test.py",
)

py_test(
    name = "cpp_format_test",
    size = "small",
    srcs = [
        "cpp_format.py",
        "cpp_format_test.py",
    ],
    data = [
        "//:.clang-format",
        "@current_llvm_toolchain_llvm//:clang-format",
    ],
    env = {
        "KWAQUE_TEST_CLANG_FORMAT": "$(rlocationpath @current_llvm_toolchain_llvm//:clang-format)",
    },
    main = "cpp_format_test.py",
)

py_test(
    name = "run_buildifier_test",
    size = "small",
    srcs = [
        "run_buildifier.py",
        "run_buildifier_test.py",
    ],
    data = ["@buildifier_prebuilt//:buildifier"],
    env = {
        "KWAQUE_TEST_BUILDIFIER": "$(rlocationpath @buildifier_prebuilt//:buildifier)",
    },
    main = "run_buildifier_test.py",
)

py_test(
    name = "verify_local_metadata_fixtures_test",
    size = "small",
    srcs = [
        "verify_format_fixtures.py",
        "verify_local_metadata_fixtures_test.py",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    main = "verify_local_metadata_fixtures_test.py",
)

# Needs Java on the host, and downloads the pinned checker.
py_binary(
    name = "run_tlc",
    srcs = ["run_tlc.py"],
    main = "run_tlc.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_test(
    name = "run_tlc_test",
    size = "small",
    srcs = [
        "run_tlc.py",
        "run_tlc_test.py",
    ],
    data = ["//specs/journal:model"],
    main = "run_tlc_test.py",
)

py_binary(
    name = "storage_device_harness",
    srcs = ["storage_device_harness.py"],
    main = "storage_device_harness.py",
    tags = ["manual"],
    visibility = ["//visibility:public"],
)

py_test(
    name = "storage_device_harness_test",
    size = "small",
    srcs = [
        "storage_device_harness.py",
        "storage_device_harness_test.py",
    ],
    main = "storage_device_harness_test.py",
)
