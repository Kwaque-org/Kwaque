load("@rules_python//python:defs.bzl", "py_test")
load("//bazel:build.bzl", "kwaque_cc_binary", "kwaque_cc_library")
load("//bazel:launcher.bzl", "kwaque_launcher")
load("//bazel:test.bzl", "kwaque_cc_seastar_gtest", "kwaque_cc_seastar_test", "kwaque_cc_test", "kwaque_py_native_test")

package(default_visibility = ["//visibility:private"])

# Parts of the storage suites, manual as the suites are (src/storage/suites).
# The storage contracts and the engine on the production file system.
test_suite(
    name = "storage_backend_tests",
    tags = ["manual"],
    tests = [
        ":engine_durability_test",
        ":local_append_allocation_test",
        ":local_append_test",
        ":local_engine_test",
        ":local_installation_test",
        ":local_qualification_test",
        ":local_reader_test",
        ":local_segment_lifecycle_test",
        ":local_store_test",
        ":storage_shutdown_test",
        ":wal_writer_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

# The engine started natively on the checked-in store image.
test_suite(
    name = "storage_golden_tests",
    tags = ["manual"],
    tests = [
        ":local_engine_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

# The engine natively at the writable bound with churn beside a foreground task.
test_suite(
    name = "storage_scale_tests",
    tags = ["manual"],
    tests = [
        ":local_engine_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

kwaque_cc_library(
    name = "exit_code",
    hdrs = ["exit_code.h"],
)

kwaque_cc_library(
    name = "startup_policy",
    srcs = ["startup_policy.cc"],
    hdrs = ["startup_policy.h"],
    deps = [
        "//src/admin:admin_limits",
        "//src/base:build_info",
        "//src/config:bootstrap_config",
        "//src/resource:resource_config",
        "@boost//:any",
        "@boost//:program_options",
        "@openssl",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shutdown_watchdog",
    srcs = ["shutdown_watchdog.cc"],
    hdrs = ["shutdown_watchdog.h"],
    deps = [
        "//src/base:logging",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "crash_limiter",
    srcs = ["crash_limiter.cc"],
    hdrs = ["crash_limiter.h"],
    deps = [
        ":directory_sync",
        ":startup_policy",
        "//src/base",
        "//src/base:logging",
        "@crc32c",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "directory_sync",
    srcs = ["directory_sync.cc"],
    hdrs = ["directory_sync.h"],
    deps = ["@seastar"],
)

kwaque_cc_library(
    name = "crash_recorder_writer",
    srcs = ["crash_recorder_writer.cc"],
    hdrs = ["crash_recorder_writer.h"],
    deps = [
        "//src/base",
        "@crc32c",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "crash_recorder",
    srcs = ["crash_recorder.cc"],
    hdrs = ["crash_recorder.h"],
    deps = [
        ":crash_recorder_writer",
        ":directory_sync",
        "//src/base",
        "//src/base:build_info",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "service_lifecycle",
    srcs = ["service_lifecycle.cc"],
    hdrs = ["service_lifecycle.h"],
    deps = [
        ":shutdown_watchdog",
        "//src/base:invariant",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "pid_file",
    srcs = ["pid_file.cc"],
    hdrs = ["pid_file.h"],
)

kwaque_cc_library(
    name = "data_directory",
    srcs = ["data_directory.cc"],
    hdrs = ["data_directory.h"],
    deps = [
        ":directory_sync",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "service_manager",
    srcs = ["service_manager.cc"],
    hdrs = ["service_manager.h"],
)

kwaque_cc_library(
    name = "host_checks",
    srcs = ["host_checks.cc"],
    hdrs = ["host_checks.h"],
    deps = [
        "//src/base",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "host_checks_test",
    srcs = ["host_checks_test.cc"],
    deps = [
        ":host_checks",
        "//src/base",
    ],
)

kwaque_cc_test(
    name = "service_manager_test",
    srcs = ["service_manager_test.cc"],
    deps = [":service_manager"],
)

py_test(
    name = "host_checks_documentation_test",
    size = "small",
    srcs = ["host_checks_documentation_test.py"],
    args = [
        "$(rootpath host_checks.cc)",
        "$(rootpath //:README.md)",
    ],
    data = [
        "host_checks.cc",
        "//:README.md",
    ],
    main = "host_checks_documentation_test.py",
)

py_test(
    name = "service_unit_test",
    size = "small",
    srcs = ["service_unit_test.py"],
    args = [
        "$(rootpath //conf:kwaque.service)",
        "$(rootpath exit_code.h)",
        "$(rootpath host_checks.h)",
    ],
    data = [
        "exit_code.h",
        "host_checks.h",
        "//conf:kwaque.service",
    ],
    main = "service_unit_test.py",
)

kwaque_cc_library(
    name = "application_internal",
    srcs = [
        "application_config.cc",
        "application_services.cc",
        "application_start.cc",
    ],
    hdrs = ["application_internal.h"],
    deps = [
        ":crash_limiter",
        ":crash_recorder",
        ":data_directory",
        ":exit_code",
        ":host_checks",
        ":pid_file",
        ":service_lifecycle",
        ":service_manager",
        ":shutdown_watchdog",
        ":startup_policy",
        "//src/admin:admin_limits",
        "//src/admin:admin_server",
        "//src/base",
        "//src/base:build_info",
        "//src/base:invariant",
        "//src/base:logging",
        "//src/base:readiness",
        "//src/config:bootstrap_config",
        "//src/observability:event",
        "//src/observability:event_identity",
        "//src/resource:resource_config",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:stop_signal",
        "//src/runtime/production:environment",
        "//src/runtime/production:random",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "application",
    srcs = ["application.cc"],
    hdrs = ["application.h"],
    visibility = ["//visibility:public"],
    deps = [
        ":application_internal",
        ":exit_code",
        ":startup_policy",
        "//src/base:build_info",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "application_test_support",
    testonly = True,
    hdrs = ["application_test_support.h"],
    deps = [
        ":application_internal",
        ":startup_policy",
        "//src/config:bootstrap_config",
        "@seastar",
    ],
)

kwaque_cc_binary(
    name = "kwaque_native",
    srcs = ["main.cc"],
    data = ["//conf:kwaque_config"],
    visibility = ["//bazel/packaging:__pkg__"],
    deps = [":application"],
)

kwaque_launcher(
    name = "kwaque",
    srcs = [
        "cpu_features.c",
        "cpu_features.h",
        "exit_code.h",
        "launcher.c",
    ],
    data = [":kwaque_native"],
    visibility = ["//visibility:public"],
)

kwaque_launcher(
    name = "launcher_fixture",
    testonly = True,
    srcs = [
        "cpu_features.h",
        "cpu_features_fixture.c",
        "exit_code.h",
        "launcher.c",
    ],
)

kwaque_py_native_test(
    name = "launcher_test",
    srcs = ["launcher_test.py"],
    args = [
        "$(rootpath :launcher_fixture)",
        "$(rootpath :kwaque)",
    ],
    data = [
        ":kwaque",
        ":launcher_fixture",
    ],
    main = "launcher_test.py",
)

kwaque_cc_test(
    name = "startup_policy_test",
    srcs = ["startup_policy_test.cc"],
    deps = [
        ":startup_policy",
        "//src/base",
        "//src/base:build_info",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_cc_binary(
    name = "failure_policy_probe",
    testonly = True,
    srcs = ["failure_policy_test.cc"],
    deps = [
        ":startup_policy",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/resource:bounded_work_queue",
        "//src/runtime:shard_affinity",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_py_native_test(
    name = "failure_policy_test",
    timeout = "moderate",
    srcs = ["failure_policy_test.py"],
    data = [":failure_policy_probe"],
    tags = [
        "resources:cpu:2",
        "resources:memory:128",
        "stress",
    ],
)

kwaque_cc_seastar_test(
    name = "startup_configuration_test",
    srcs = ["startup_configuration_test.cc"],
    cpu = 2,
    memory = "256MiB",
    tags = ["stress"],
    deps = [
        ":application_internal",
        ":application_test_support",
        ":startup_policy",
        "//src/admin:admin_server",
        "@boost//:program_options",
    ],
)

kwaque_cc_test(
    name = "application_header_test",
    srcs = ["application_header_test.cc"],
    deps = [":application"],
)

kwaque_cc_test(
    name = "pid_file_test",
    srcs = ["pid_file_test.cc"],
    tags = ["stress"],
    deps = [":pid_file"],
)

kwaque_cc_seastar_test(
    name = "broker_headroom_test",
    timeout = "moderate",
    srcs = ["broker_headroom_test.cc"],
    cpu = 1,
    memory = "192MiB",
    # A saturated broker must serve a full scrape within a wall-clock deadline.
    tags = ["exclusive"],
    deps = [
        ":application_internal",
        ":application_test_support",
        "//src/admin:admin_limits",
        "//src/base",
        "//src/config:bootstrap_config",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime/production:environment",
    ],
)

kwaque_cc_seastar_test(
    name = "application_lifecycle_test",
    srcs = ["application_lifecycle_test.cc"],
    cpu = 1,
    memory = "128MiB",
    tags = ["stress"],
    deps = [
        ":application",
        ":application_internal",
        ":application_test_support",
        ":service_lifecycle",
        "//src/base",
    ],
)

kwaque_cc_seastar_test(
    name = "metrics_lifecycle_test",
    srcs = ["metrics_lifecycle_test.cc"],
    cpu = 2,
    memory = "256MiB",
    deps = [
        "//src/admin:admin_limits",
        "//src/admin:admin_server",
        "//src/base",
        "//src/base:metric_schema",
        "//src/observability:event_identity",
        "//src/resource:resource_config",
        "//src/resource:resource_registry",
        "//src/runtime/production:environment",
    ],
)

kwaque_cc_seastar_test(
    name = "data_directory_test",
    srcs = ["data_directory_test.cc"],
    cpu = 1,
    memory = "128MiB",
    deps = [":data_directory"],
)

kwaque_py_native_test(
    name = "version_cli_test",
    srcs = ["version_cli_test.py"],
    args = ["$(rootpath :kwaque)"],
    data = [":kwaque"],
    main = "version_cli_test.py",
)

kwaque_py_native_test(
    name = "config_cli_test",
    timeout = "moderate",
    srcs = ["config_cli_test.py"],
    args = [
        "$(rootpath :kwaque)",
        "$(rootpath //conf:kwaque_config)",
        "$(rootpath testdata/alternate.yaml)",
    ],
    data = [
        "testdata/alternate.yaml",
        ":kwaque",
        "//conf:kwaque_config",
    ],
    main = "config_cli_test.py",
    tags = [
        "requires-network",
        "resources:cpu:4",
        "resources:memory:384",
    ],
    deps = ["//tests/smoke:broker_test_support"],
)

kwaque_cc_seastar_test(
    name = "shutdown_watchdog_test",
    srcs = ["shutdown_watchdog_test.cc"],
    tags = ["stress"],
    deps = [
        ":service_lifecycle",
        ":shutdown_watchdog",
    ],
)

kwaque_cc_seastar_test(
    name = "crash_limiter_test",
    srcs = ["crash_limiter_test.cc"],
    tags = ["stress"],
    deps = [
        ":crash_limiter",
        ":directory_sync",
        ":startup_policy",
        "//src/base",
        "@crc32c",
    ],
)

kwaque_cc_test(
    name = "crash_recorder_writer_test",
    srcs = ["crash_recorder_writer_test.cc"],
    deps = [
        ":crash_recorder_writer",
        "@crc32c",
    ],
)

kwaque_cc_seastar_test(
    name = "crash_recorder_test",
    srcs = ["crash_recorder_test.cc"],
    tags = ["stress"],
    deps = [
        ":crash_recorder",
        ":crash_recorder_writer",
        ":directory_sync",
        "//src/base",
        "@crc32c",
    ],
)

kwaque_cc_seastar_test(
    name = "application_shutdown_test",
    srcs = ["application_shutdown_test.cc"],
    cpu = 2,
    memory = "384MiB",
    tags = ["stress"],
    deps = [
        ":application_internal",
        ":application_test_support",
        ":pid_file",
        "//src/base",
        "//src/runtime/production:environment",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_shutdown_test",
    srcs = ["storage_shutdown_test.cc"],
    cpu = 2,
    memory = "384MiB",
    deps = [
        ":application_internal",
        ":application_test_support",
        "//src/base",
        "//src/runtime:cross_shard",
        "//src/runtime/production:environment",
        "//src/runtime/testing:test_directory",
        "//src/storage/tests:completion_contract",
    ],
)

kwaque_cc_binary(
    name = "crash_recorder_probe",
    testonly = True,
    srcs = ["crash_recorder_probe.cc"],
    deps = [
        ":crash_recorder",
        ":startup_policy",
        "//src/base",
        "//src/base:invariant",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_py_native_test(
    name = "crash_recorder_process_test",
    timeout = "moderate",
    srcs = ["crash_recorder_test.py"],
    data = [":crash_recorder_probe"],
    main = "crash_recorder_test.py",
    tags = ["stress"],
)

kwaque_cc_library(
    name = "storage_directories",
    srcs = ["storage_directories.cc"],
    hdrs = ["storage_directories.h"],
    deps = [
        ":pid_file",
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:file_error_internal",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "local_store_test",
    srcs = ["local_store_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    deps = [
        ":pid_file",
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime/production:file",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_installation_test",
    srcs = ["local_installation_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":pid_file",
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_installation_contract",
        "//src/storage/tests:segment_qualification_contract",
        "//src/storage/tests:segment_reader_contract",
        "//src/storage/tests:segment_writer_contract",
        "//src/storage/tests:sparse_index_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_append_test",
    timeout = "moderate",
    srcs = [
        "local_append_test.cc",
        "native_store_test_support.h",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    # The cases of 64 requests holding units take a 96 MiB appends budget,
    # more than the foreground class's share of 256 MiB.
    memory = "512MiB",
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:recovery_successor_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_segment_lifecycle_test",
    timeout = "moderate",
    srcs = [
        "local_segment_lifecycle_test.cc",
        "native_store_test_support.h",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "512MiB",
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:segment_lifecycle_contract",
    ],
)

# What one acceptance allocates, counted by Seastar's allocator.
kwaque_cc_seastar_test(
    name = "local_append_allocation_test",
    timeout = "moderate",
    srcs = [
        "local_append_allocation_test.cc",
        "native_store_test_support.h",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "512MiB",
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_engine_test",
    timeout = "moderate",
    srcs = [
        "local_engine_test.cc",
        "native_store_test_support.h",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/config:bootstrap_config",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_fixture_contract",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_engine_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:recovery_successor_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_engine_wide_test",
    timeout = "long",
    srcs = [
        "local_engine_wide_test.cc",
        "native_store_test_support.h",
    ],
    memory = "4GiB",
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_engine_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_binary(
    name = "engine_durability_probe",
    testonly = True,
    srcs = [
        "engine_durability_probe.cc",
        "native_store_test_support.h",
    ],
    visibility = ["//visibility:public"],
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_engine_contract",
        "//src/storage/tests:local_store_contract",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_py_native_test(
    name = "engine_durability_test",
    timeout = "moderate",
    srcs = ["engine_durability_test.py"],
    data = [":engine_durability_probe"],
    main = "engine_durability_test.py",
)

kwaque_cc_seastar_test(
    name = "local_reader_test",
    timeout = "moderate",
    srcs = ["local_reader_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    deps = [
        ":pid_file",
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_reader_contract",
        "//src/storage/tests:recovery_contract",
        "//src/storage/tests:segment_scan_contract",
        "//src/storage/tests:wal_scan_contract",
    ],
)

kwaque_cc_seastar_gtest(
    name = "local_qualification_test",
    timeout = "moderate",
    srcs = ["local_qualification_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    linkstatic = True,
    deps = [
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:file",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_qualification_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "wal_writer_test",
    srcs = ["wal_writer_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":pid_file",
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/observability:event_identity",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:environment",
        "//src/runtime/production:file",
        "//src/runtime/production:timer",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:wal_append_contract",
        "//src/storage/tests:wal_commit_lifecycle_contract",
        "//src/storage/tests:wal_commit_qualification_contract",
        "//src/storage/tests:wal_durability_contract",
        "//src/storage/tests:wal_group_commit_contract",
        "//src/storage/tests:wal_lifecycle_contract",
        "//src/storage/tests:wal_qualification_contract",
        "//src/storage/tests:wal_rotation_contract",
        "//src/storage/tests:wal_writer_contract",
    ],
)
