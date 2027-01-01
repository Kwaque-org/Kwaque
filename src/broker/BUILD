load("@rules_python//python:defs.bzl", "py_test")
load("//bazel:build.bzl", "kwaque_cc_binary", "kwaque_cc_library")
load("//bazel:launcher.bzl", "kwaque_launcher")
load("//bazel:test.bzl", "kwaque_cc_benchmark", "kwaque_cc_seastar_gtest", "kwaque_cc_seastar_test", "kwaque_cc_test", "kwaque_py_native_test")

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
        ":storage_stage_test",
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
    name = "identity_text",
    srcs = ["identity_text.cc"],
    hdrs = ["identity_text.h"],
    deps = ["//src/model:identity"],
)

kwaque_cc_library(
    name = "start_verdict",
    srcs = ["start_verdict.cc"],
    hdrs = ["start_verdict.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:file_error",
        "//src/storage:device_placement",
        "//src/storage:local_store_config",
    ],
)

kwaque_cc_test(
    name = "start_verdict_test",
    srcs = ["start_verdict_test.cc"],
    deps = [
        ":start_verdict",
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:file_error",
    ],
)

kwaque_cc_library(
    name = "off_shard_call",
    hdrs = ["off_shard_call.h"],
    deps = ["@seastar"],
)

kwaque_cc_seastar_test(
    name = "off_shard_call_test",
    srcs = ["off_shard_call_test.cc"],
    deps = [":off_shard_call"],
)

kwaque_cc_library(
    name = "startup_policy",
    srcs = ["startup_policy.cc"],
    hdrs = ["startup_policy.h"],
    implementation_deps = ["@fmt"],
    deps = [
        ":identity_text",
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
        "//src/codec:crc32c",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "damage_marker",
    srcs = ["damage_marker.cc"],
    hdrs = ["damage_marker.h"],
    deps = [
        "//src/base",
        "//src/base:fixed_text",
    ],
)

kwaque_cc_test(
    name = "damage_marker_test",
    srcs = ["damage_marker_test.cc"],
    deps = [":damage_marker"],
)

kwaque_cc_library(
    name = "fatal_action",
    srcs = ["fatal_action.cc"],
    hdrs = ["fatal_action.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":damage_marker",
        ":exit_code",
        "//src/base",
        "//src/base:fixed_text",
        "//src/base:invariant",
        "//src/runtime:error",
        "//src/runtime:stall_watch",
    ],
)

kwaque_cc_binary(
    name = "fatal_action_probe",
    testonly = True,
    srcs = ["fatal_action_probe.cc"],
    deps = [
        ":crash_limiter",
        ":crash_recorder",
        ":fatal_action",
        ":startup_policy",
        "//src/base:error",
        "//src/base:invariant",
        "//src/config:bootstrap_config",
        "//src/runtime:error",
        "//src/runtime:file_flight",
        "//src/runtime:stall_watch",
        "//src/runtime/production:stall_judge",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_py_native_test(
    name = "fatal_action_process_test",
    timeout = "moderate",
    srcs = ["fatal_action_test.py"],
    data = [":fatal_action_probe"],
    main = "fatal_action_test.py",
    tags = [
        "requires-network",
        "resources:cpu:2",
        "resources:memory:256",
        "stress",
    ],
    deps = ["//tests/smoke:broker_test_support"],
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
        "//src/base:fixed_text",
        "//src/codec:crc32c",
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
        ":start_verdict",
        "//src/runtime:file_error_internal",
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

kwaque_cc_library(
    name = "device_probe",
    srcs = ["device_probe.cc"],
    hdrs = ["device_probe.h"],
    deps = [
        ":off_shard_call",
        "//src/base",
        "//src/storage:footer_format",
        "//src/storage:format_context",
        "//src/storage:local_paths",
        "//src/storage:local_segment",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "device_probe_test",
    srcs = ["device_probe_test.cc"],
    data = ["testdata/block_tree_lvm_crypt_partition.txt"],
    deps = [
        ":device_probe",
        "//src/storage:local_paths",
    ],
)

kwaque_cc_seastar_test(
    name = "host_checks_test",
    srcs = ["host_checks_test.cc"],
    deps = [
        ":host_checks",
        ":log_capture_test_support",
        "//src/base",
    ],
)

kwaque_cc_library(
    name = "notify_socket_test_support",
    testonly = True,
    hdrs = ["notify_socket_test_support.h"],
)

kwaque_cc_test(
    name = "service_manager_test",
    srcs = ["service_manager_test.cc"],
    deps = [
        ":notify_socket_test_support",
        ":service_manager",
    ],
)

# The start's report to the service manager: each step, and a timeout
# extension each period its file operations advanced.
kwaque_cc_library(
    name = "start_report",
    srcs = ["start_report.cc"],
    hdrs = ["start_report.h"],
    deps = [
        ":service_manager",
        "//src/base:invariant",
        "//src/base:logging",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:shard_affinity",
        "@fmt",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "start_report_test",
    srcs = ["start_report_test.cc"],
    deps = [
        ":notify_socket_test_support",
        ":service_manager",
        ":start_report",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime/production:clocks",
        "//src/runtime/testing/contracts:native_shard_timer",
    ],
)

py_test(
    name = "host_checks_documentation_test",
    size = "small",
    srcs = ["host_checks_documentation_test.py"],
    args = [
        "$(rootpath host_checks.cc)",
        "$(rootpath //docs:installation.md)",
    ],
    data = [
        "host_checks.cc",
        "//docs:installation.md",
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
        "$(rootpath //docs:operations.md)",
    ],
    data = [
        "exit_code.h",
        "host_checks.h",
        "//conf:kwaque.service",
        "//docs:operations.md",
    ],
    main = "service_unit_test.py",
)

kwaque_cc_library(
    name = "reactor_headroom",
    hdrs = ["reactor_headroom.h"],
    deps = [
        "//src/base",
        "//src/resource:resource_config",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "reactor_headroom_test",
    srcs = ["reactor_headroom_test.cc"],
    # A shard of 1 GiB: its page array alone fills a headroom of 16 MiB.
    memory = "1GiB",
    deps = [
        ":reactor_headroom",
        "//src/base",
        "//src/storage:shard_objects",
    ],
)

kwaque_cc_library(
    name = "storage_plan",
    srcs = ["storage_plan.cc"],
    hdrs = ["storage_plan.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":fatal_action",
        ":reactor_headroom",
        ":start_verdict",
        "//src/admin:admin_limits",
        "//src/base",
        "//src/base:error",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/bytes:allocation_profile",
        "//src/codec:limits",
        "//src/config:bootstrap_config",
        "//src/metadata:group_machine",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/resource:resource_config",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime:error",
        "//src/runtime:stall_watch",
        "//src/storage:local_engine_fitting",
        "//src/storage:local_root",
        "//src/storage:local_store_bootstrap",
        "//src/storage:space_sampler",
        "//src/storage:wal_writer",
        "//src/storage:workload_budget",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "topic_defaults",
    srcs = ["topic_defaults.cc"],
    hdrs = ["topic_defaults.h"],
    implementation_deps = [
        ":startup_policy",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/runtime:time",
        "//src/storage:footer_format",
        "//src/storage:format_context",
    ],
    deps = [
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/codec:limits",
        "//src/config:bootstrap_config",
        "//src/model:topic_policy",
        "//src/storage:local_engine_fitting",
        "//src/storage:local_metadata",
        "//src/storage:segment_writer_state",
    ],
)

kwaque_cc_test(
    name = "topic_defaults_test",
    srcs = ["topic_defaults_test.cc"],
    data = ["//docs:configuration.md"],
    deps = [
        ":startup_policy",
        ":storage_plan",
        ":topic_defaults",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/codec:limits",
        "//src/config:bootstrap_config",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:topic_policy",
        "//src/runtime:time",
        "//src/storage:format_context",
        "//src/storage:local_engine_fitting",
        "//src/storage:local_metadata",
        "//src/storage:segment_writer_state",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_plan_test",
    # With KWAQUE_FULL_SWEEPS, two plans at every MiB from 64 MiB to 1 GiB.
    timeout = "long",
    srcs = ["storage_plan_test.cc"],
    memory = "512MiB",
    deps = [
        ":fatal_action",
        ":reactor_headroom",
        ":startup_policy",
        ":storage_directories",
        ":storage_plan",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/config:bootstrap_config",
        "//src/metadata:group_machine",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:stall_watch",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/storage:local_engine_fitting",
        "//src/storage:local_store_bootstrap",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
    ],
)

kwaque_cc_library(
    name = "storage_actions",
    srcs = ["storage_actions.cc"],
    hdrs = ["storage_actions.h"],
    deps = [
        ":fatal_action",
        ":start_verdict",
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:time",
        "//src/storage:device_placement",
        "//src/storage:local_append",
        "//src/storage:local_engine",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage:segment_lifecycle",
        "@fmt",
    ],
)

kwaque_cc_library(
    name = "pressure_episodes",
    srcs = ["pressure_episodes.cc"],
    hdrs = ["pressure_episodes.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        "//src/base:readiness",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_pressure",
    srcs = ["journal_pressure.cc"],
    hdrs = ["journal_pressure.h"],
    implementation_deps = ["//src/runtime:time"],
    deps = [
        ":pressure_episodes",
        "//src/base:logging",
        "//src/base:readiness",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:shard_affinity",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "metadata_start",
    srcs = ["metadata_start.cc"],
    hdrs = ["metadata_start.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":start_verdict",
        "//src/base",
        "//src/base:error",
        "//src/metadata:apply",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/metadata:state_account",
        "//src/metadata:state_load",
        "//src/model:identity",
        "//src/model:topic_policy",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/runtime:error",
        "//src/runtime:file",
        "@fmt",
    ],
)

# One shard's metadata: its journal and all that runs over it.
kwaque_cc_library(
    name = "metadata_event",
    srcs = ["metadata_event.cc"],
    hdrs = ["metadata_event.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":identity_text",
        ":topic_defaults",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/model:outcome",
        "//src/model:topic_policy",
        "//src/observability:event",
        "//src/raft:journal_types",
        "@fmt",
        "@seastar",
    ],
)

kwaque_cc_test(
    name = "metadata_event_test",
    srcs = ["metadata_event_test.cc"],
    deps = [
        ":metadata_event",
        "//src/base",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:position",
        "//src/model:topic_name",
        "//src/model:topic_policy",
        "//src/observability:event",
        "//src/raft:journal_types",
        "//src/resource:workload_class",
        "//src/runtime:time",
    ],
)

kwaque_cc_library(
    name = "shard_metadata",
    hdrs = ["shard_metadata.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":journal_pressure",
        ":metadata_event",
        ":metadata_start",
        ":pressure_episodes",
        ":start_verdict",
        "//src/base",
        "//src/base:error",
        "//src/base:invariant",
        "//src/base:logging",
        "//src/bytes:fragmented_buffer",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/metadata:apply",
        "//src/metadata:capacity",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:metrics",
        "//src/metadata:objects",
        "//src/metadata:producer_expiry",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata:state_account",
        "//src/model:identity",
        "//src/model:identity_mint",
        "//src/model:served_time",
        "//src/model:topic_policy",
        "//src/raft:group_log",
        "//src/raft:group_snapshots",
        "//src/raft:journal",
        "//src/raft:journal_creation",
        "//src/raft:journal_files",
        "//src/raft:journal_reclaim",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_source",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:first_failure",
        "//src/runtime:gcra",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/storage:device_latch",
        "//src/storage:local_paths",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "//src/storage:zero_fill",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "storage_pressure",
    srcs = ["storage_pressure.cc"],
    hdrs = ["storage_pressure.h"],
    deps = [
        ":pressure_episodes",
        ":storage_actions",
        "//src/base:logging",
        "//src/base:readiness",
        "//src/runtime:deadlines",
        "//src/runtime:shard_affinity",
        "//src/storage:local_append",
        "//src/storage:segment_lifecycle",
    ],
)

kwaque_cc_library(
    name = "device_states",
    srcs = ["device_states.cc"],
    hdrs = ["device_states.h"],
    deps = [
        "//src/base:logging",
        "//src/base:metric_schema",
        "//src/observability:event",
        "//src/runtime:file",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/storage:device_placement",
        "//src/storage:metrics",
        "//src/storage:space_sampler",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "log_capture_test_support",
    testonly = True,
    hdrs = ["log_capture_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = ["@seastar"],
)

kwaque_cc_seastar_gtest(
    name = "journal_pressure_test",
    srcs = ["journal_pressure_test.cc"],
    memory = "256MiB",
    deps = [
        ":journal_pressure",
        ":log_capture_test_support",
        ":pressure_episodes",
        "//src/base:readiness",
        "//src/runtime:deadlines",
        "//src/runtime:time",
        "//src/runtime/testing/contracts:hand_alarm",
    ],
)

# The pressure sink's episodes on a hand-rung clock, and a flapping ceiling
# through the readiness owner.
kwaque_cc_seastar_gtest(
    name = "storage_pressure_test",
    srcs = ["storage_pressure_test.cc"],
    cpu = 2,
    memory = "256MiB",
    deps = [
        ":log_capture_test_support",
        ":storage_pressure",
        "//src/admin:admin_server",
        "//src/admin:admin_server_test_support",
        "//src/base:readiness",
        "//src/runtime:deadlines",
        "//src/runtime:time",
        "//src/runtime/testing/contracts:hand_alarm",
        "//src/storage:local_append",
        "//src/storage:segment_lifecycle",
    ],
)

# A scrape of the broker-wide device families at eight devices and many shards.
kwaque_cc_benchmark(
    name = "device_view_bench",
    srcs = ["device_view_bench.cc"],
    memory = "256MiB",
    deps = [
        ":device_states",
        "//src/base",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:time",
        "//src/storage:space_sampler",
        "@seastar",
    ],
)

kwaque_cc_test(
    name = "device_states_test",
    srcs = ["device_states_test.cc"],
    deps = [
        ":device_states",
        "//src/observability:event",
        "//src/runtime:time",
    ],
)

kwaque_cc_test(
    name = "storage_actions_test",
    srcs = ["storage_actions_test.cc"],
    deps = [
        ":storage_actions",
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:file_error",
        "//src/runtime:time",
        "//src/storage:device_placement",
        "//src/storage:local_append",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
    ],
)

kwaque_cc_library(
    name = "storage_stage",
    hdrs = ["storage_stage.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":device_states",
        ":fatal_action",
        ":metadata_event",
        ":metadata_start",
        ":reactor_headroom",
        ":shard_metadata",
        ":start_verdict",
        ":storage_actions",
        ":storage_plan",
        ":storage_pressure",
        ":topic_defaults",
        "//src/base",
        "//src/base:invariant",
        "//src/base:logging",
        "//src/base:readiness",
        "//src/codec:cooperative",
        "//src/metadata:metrics",
        "//src/metadata:service",
        "//src/model:identity_mint",
        "//src/model:topic_policy",
        "//src/raft:journal_files",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:first_failure",
        "//src/runtime:shard_affinity",
        "//src/runtime:sharded_service",
        "//src/runtime:stall_watch",
        "//src/runtime:time",
        "//src/storage:device_placement",
        "//src/storage:idle_probe",
        "//src/storage:local_append",
        "//src/storage:local_engine",
        "//src/storage:local_metadata",
        "//src/storage:local_metadata_file",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage:metrics",
        "//src/storage:segment_lifecycle",
        "//src/storage:space_sampler",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "storage_sampling",
    hdrs = ["storage_sampling.h"],
    deps = [
        ":device_states",
        ":fatal_action",
        ":storage_stage",
        "//src/base:logging",
        "//src/runtime:cross_shard",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime:shard_affinity",
        "//src/storage:local_store_config",
        "//src/storage:space_sampler",
        "@seastar",
    ],
)

# What the stage's tests share on the production and the simulated file
# systems: the store's devices and the plan a stage is set up with.
kwaque_cc_library(
    name = "storage_stage_plan_test_support",
    testonly = True,
    hdrs = ["storage_stage_plan_test_support.h"],
    visibility = ["//src/simulation/tests:__pkg__"],
    deps = [
        ":storage_plan",
        ":storage_stage",
        "//src/config:bootstrap_config",
        "//src/resource:resource_config",
        "//src/storage:local_store_config",
        "//src/storage/tests:local_engine_configuration",
    ],
)

# The storage stage on every shard at once.
kwaque_cc_seastar_test(
    name = "storage_stage_test",
    timeout = "moderate",
    srcs = [
        "native_store_test_support.h",
        "storage_stage_test.cc",
        "storage_stage_test_support.h",
    ],
    cpu = 3,
    memory = "768MiB",
    deps = [
        ":device_lock_test_support",
        ":fatal_action",
        ":storage_actions",
        ":storage_directories",
        ":storage_plan",
        ":storage_sampling",
        ":storage_stage",
        ":storage_stage_plan_test_support",
        "//src/admin:admin_limits",
        "//src/base",
        "//src/base:logging",
        "//src/base:metric_schema",
        "//src/codec:cooperative",
        "//src/metadata:group_machine",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:topic_name",
        "//src/observability:event_identity",
        "//src/raft:journal",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:sharded_service",
        "//src/runtime:stall_watch",
        "//src/runtime/production:clocks",
        "//src/runtime/production:environment",
        "//src/runtime/production:file",
        "//src/runtime/production:stall_judge",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_engine",
        "//src/storage:local_paths",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:local_store_walks",
    ],
)

kwaque_cc_binary(
    name = "storage_stage_probe",
    testonly = True,
    srcs = [
        "native_store_test_support.h",
        "storage_stage_probe.cc",
        "storage_stage_test_support.h",
    ],
    deps = [
        ":crash_limiter",
        ":crash_recorder",
        ":device_lock_test_support",
        ":fatal_action",
        ":startup_policy",
        ":storage_actions",
        ":storage_directories",
        ":storage_plan",
        ":storage_sampling",
        ":storage_stage",
        ":storage_stage_plan_test_support",
        "//src/base",
        "//src/base:logging",
        "//src/codec:cooperative",
        "//src/config:bootstrap_config",
        "//src/observability:event_identity",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:first_failure",
        "//src/runtime:sharded_service",
        "//src/runtime:stall_watch",
        "//src/runtime/production:clocks",
        "//src/runtime/production:environment",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:device_placement",
        "//src/storage:local_append",
        "//src/storage:local_engine",
        "//src/storage:local_paths",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_config",
        "//src/storage:space_sampler",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_engine_test_access",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:local_store_walks",
        "@boost//:program_options",
        "@seastar",
    ],
)

# The storage stage's failure actions end the process as their table says.
kwaque_py_native_test(
    name = "storage_stage_process_test",
    timeout = "moderate",
    srcs = ["storage_stage_test.py"],
    data = [":storage_stage_probe"],
    main = "storage_stage_test.py",
    tags = [
        "resources:cpu:3",
        "resources:memory:1024",
    ],
    deps = ["//tests/smoke:broker_test_support"],
)

kwaque_cc_library(
    name = "application_internal",
    srcs = [
        "application_config.cc",
        "application_services.cc",
        "application_start.cc",
        "application_store.cc",
    ],
    hdrs = [
        "application_internal.h",
        "application_storage.h",
    ],
    deps = [
        ":crash_limiter",
        ":crash_recorder",
        ":damage_marker",
        ":data_directory",
        ":device_probe",
        ":device_states",
        ":directory_sync",
        ":exit_code",
        ":fatal_action",
        ":host_checks",
        ":identity_text",
        ":metadata_event",
        ":pid_file",
        ":service_lifecycle",
        ":service_manager",
        ":shutdown_watchdog",
        ":start_report",
        ":start_verdict",
        ":startup_policy",
        ":storage_actions",
        ":storage_directories",
        ":storage_plan",
        ":storage_sampling",
        ":storage_stage",
        ":store_judgement",
        ":topic_defaults",
        "//src/admin:admin_limits",
        "//src/admin:admin_server",
        "//src/base",
        "//src/base:build_info",
        "//src/base:error",
        "//src/base:invariant",
        "//src/base:logging",
        "//src/base:metric_schema",
        "//src/base:readiness",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/config:bootstrap_config",
        "//src/metadata:apply",
        "//src/model:identity",
        "//src/model:identity_mint",
        "//src/model:topic_policy",
        "//src/observability:event",
        "//src/observability:event_identity",
        "//src/raft:journal_types",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:abort_subscription",
        "//src/runtime:cross_shard",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:file_error_internal",
        "//src/runtime:shard_affinity",
        "//src/runtime:sharded_service",
        "//src/runtime:stall_watch",
        "//src/runtime:stop_signal",
        "//src/runtime:time",
        "//src/runtime/production:clocks",
        "//src/runtime/production:environment",
        "//src/runtime/production:random",
        "//src/runtime/production:stall_judge",
        "//src/storage:device_placement",
        "//src/storage:format_context",
        "//src/storage:fragment_table",
        "//src/storage:idle_probe",
        "//src/storage:local_engine",
        "//src/storage:local_engine_fitting",
        "//src/storage:local_metadata",
        "//src/storage:local_paths",
        "//src/storage:local_segment",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_config",
        "//src/storage:local_store_inspection",
        "//src/storage:workload_budget",
        "@boost//:program_options",
        "@fmt",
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
        ":storage_plan",
        "//src/base",
        "//src/config:bootstrap_config",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata/tests:group_fixture",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_source",
        "//src/runtime:stall_watch",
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
        "//src/admin:admin_server_test_support",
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
    # A shard with a storage device needs the memory its budget plan derives.
    memory = "256MiB",
    # A saturated broker must serve a full scrape within a wall-clock deadline.
    tags = ["exclusive"],
    deps = [
        ":application_internal",
        ":application_test_support",
        ":reactor_headroom",
        "//src/admin:admin_limits",
        "//src/admin:admin_server_test_support",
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
    # Its brokers sync real files: up to 31 s of them beside other tests that do.
    timeout = "moderate",
    srcs = ["application_lifecycle_test.cc"],
    cpu = 1,
    # A shard with storage devices needs the memory its budget plan derives, and
    # one start is refused for less than the largest batches need.
    memory = "384MiB",
    tags = ["stress"],
    deps = [
        ":application",
        ":application_internal",
        ":application_test_support",
        ":reactor_headroom",
        ":service_lifecycle",
        ":storage_directories",
        ":storage_plan",
        "//src/admin:admin_limits",
        "//src/admin:admin_server_test_support",
        "//src/base",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/storage:local_engine_fitting",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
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
        "//src/admin:admin_server_test_support",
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
        "resources:memory:1024",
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
        ":startup_policy",
        "//src/base",
        "//src/config:bootstrap_config",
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
    # Its starts are those of a production broker, which takes no io_uring.
    target_compatible_with = select({
        "//bazel:reactor_backend_io_uring": ["@platforms//:incompatible"],
        "//conditions:default": [],
    }),
    deps = [
        ":application_internal",
        ":application_test_support",
        ":damage_marker",
        ":pid_file",
        ":startup_policy",
        "//src/admin:admin_server_test_support",
        "//src/base",
        "//src/runtime/production:environment",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_shutdown_test",
    # Some forty starts of a broker, most of which write each shard's WAL files.
    timeout = "moderate",
    srcs = ["storage_shutdown_test.cc"],
    cpu = 2,
    # A shard's storage plan holds from 200 MiB.
    memory = "768MiB",
    deps = [
        ":application_internal",
        ":application_test_support",
        ":damage_marker",
        ":log_capture_test_support",
        ":notify_socket_test_support",
        ":startup_policy",
        "//src/admin:admin_server_test_support",
        "//src/base",
        "//src/config:bootstrap_config",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/raft:journal_types",
        "//src/runtime:cross_shard",
        "//src/runtime/production:environment",
        "//src/runtime/testing:test_directory",
        "//src/storage:device_placement",
        "//src/storage:local_engine",
        "//src/storage:local_paths",
        "//src/storage/tests:completion_contract",
    ],
)

# A start with an allocation failing in each of its steps, on either shard,
# one a round: some sixty starts of a broker with two storage devices, the
# steps from the storage step on each round in a process of its own.
kwaque_cc_binary(
    name = "application_allocation_probe",
    testonly = True,
    srcs = ["application_allocation_probe.cc"],
    deps = [
        ":application_internal",
        ":application_test_support",
        ":startup_policy",
        "//src/admin:admin_server_test_support",
        "//src/base",
        "//src/config:bootstrap_config",
        "//src/runtime/testing:allocation_failures",
        "@boost//:program_options",
        "@seastar",
    ],
)

kwaque_py_native_test(
    name = "application_allocation_test",
    timeout = "moderate",
    srcs = ["application_allocation_test.py"],
    data = [":application_allocation_probe"],
    main = "application_allocation_test.py",
    tags = [
        "resources:cpu:2",
        "resources:memory:1024",
    ],
    deps = ["//tests/smoke:broker_test_support"],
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
    name = "store_judgement",
    srcs = ["store_judgement.cc"],
    hdrs = ["store_judgement.h"],
    deps = [
        ":identity_text",
        ":start_verdict",
        "//src/base:error",
        "//src/model:identity",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/storage:device_placement",
        "//src/storage:local_metadata",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_inspection",
    ],
)

kwaque_cc_seastar_test(
    name = "store_judgement_test",
    srcs = ["store_judgement_test.cc"],
    deps = [
        ":identity_text",
        ":start_verdict",
        ":store_judgement",
        "//src/base:error",
        "//src/model:identity",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/storage:local_metadata",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_config",
        "//src/storage:local_store_inspection",
    ],
)

kwaque_cc_library(
    name = "storage_directories",
    srcs = ["storage_directories.cc"],
    hdrs = ["storage_directories.h"],
    deps = [
        ":off_shard_call",
        ":pid_file",
        ":start_verdict",
        "//src/base:error",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:file_error_internal",
        "//src/storage:device_placement",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "@seastar",
    ],
)

# The store step's locks, for a test that has specs.
kwaque_cc_library(
    name = "device_lock_test_support",
    testonly = True,
    hdrs = ["device_lock_test_support.h"],
    deps = [
        ":start_verdict",
        ":storage_directories",
        "//src/runtime:error",
        "//src/storage:local_store_config",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "local_store_test",
    srcs = ["local_store_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    deps = [
        ":device_lock_test_support",
        ":pid_file",
        ":start_verdict",
        ":storage_directories",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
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
    # Its cases sync real files: some 20 s of them alone, and several times that
    # beside other tests that do.
    timeout = "moderate",
    srcs = ["local_installation_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":device_lock_test_support",
        ":pid_file",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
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

kwaque_cc_benchmark(
    name = "journal_bench",
    srcs = [
        "journal_bench.cc",
        "native_store_test_support.h",
    ],
    memory = "512MiB",
    deps = [
        ":device_lock_test_support",
        ":storage_directories",
        "//src/base",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft/tests:journal_contract",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:deadlines",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_test",
    timeout = "moderate",
    srcs = [
        "metadata_journal_test.cc",
        "native_store_test_support.h",
    ],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "512MiB",
    deps = [
        ":device_lock_test_support",
        ":storage_directories",
        "//src/base",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft/tests:journal_contract",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:deadlines",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:test_directory",
        "//src/runtime/testing/contracts:native_shard_timer",
        "//src/storage:local_store_config",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_store_contract",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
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
        "//src/storage/tests:engine_budgets",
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
        ":device_lock_test_support",
        ":pid_file",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/resource:resource_manager",
        "//src/resource:resource_registry",
        "//src/resource:workload_class",
        "//src/runtime:file",
        "//src/runtime/production:clocks",
        "//src/runtime/production:file",
        "//src/runtime/testing:test_directory",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_reader_contract",
        "//src/storage/tests:log_tail_contract",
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
        ":device_lock_test_support",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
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
    # Its cases sync real files: 7 to 8 s alone, and 68 s once beside other
    # tests that do.
    timeout = "moderate",
    srcs = ["wal_writer_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":device_lock_test_support",
        ":pid_file",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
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
