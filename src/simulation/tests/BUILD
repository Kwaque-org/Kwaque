load("//bazel:build.bzl", "kwaque_cc_binary", "kwaque_cc_library")
load(
    "//bazel:test.bzl",
    "kwaque_cc_benchmark",
    "kwaque_cc_fuzz_test",
    "kwaque_cc_seastar_gtest",
    "kwaque_cc_seastar_test",
    "kwaque_cc_test",
    "kwaque_fuzz_signal_canary_test",
    "kwaque_py_native_test",
)

package(default_visibility = ["//visibility:private"])

kwaque_cc_seastar_test(
    name = "storage_completion_test",
    srcs = ["storage_completion_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler_driver",
        "//src/storage/tests:completion_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_stage_test",
    srcs = ["storage_stage_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/base:readiness",
        "//src/broker:fatal_action",
        "//src/broker:start_verdict",
        "//src/broker:storage_plan",
        "//src/broker:storage_stage",
        "//src/broker:storage_stage_plan_test_support",
        "//src/codec:cooperative",
        "//src/resource:workload_class",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:sharded_service",
        "//src/runtime:stall_watch",
        "//src/runtime/testing:test_directory",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/storage:idle_probe",
        "//src/storage:local_paths",
        "//src/storage:local_store_bootstrap",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_engine_test_access",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:local_store_walks",
    ],
)

test_suite(
    name = "determinism_goldens",
    tests = [
        ":determinism_test",
        ":deterministic_random_test",
        ":event_trace_test",
        ":fault_schedule_test",
        ":fuzz_reproduction_test",
        ":philox_kat_test",
        "//src/observability:event_codec_goldens",
    ],
    visibility = ["//visibility:public"],
)

# Parts of the storage suites, manual as the suites are (src/storage/suites).
# The storage contracts, histories and sweeps on the simulated file system.
test_suite(
    name = "storage_crash_tests",
    tags = ["manual"],
    tests = [
        ":engine_history_damage_test",
        ":engine_history_start_test",
        ":engine_history_test",
        ":journal_history_test",
        ":journal_recovery_fuzz_cases_test",
        ":journal_stage_history_test",
        ":journal_trace_test",
        ":local_append_test",
        ":local_engine_test",
        ":local_publication_test",
        ":local_recovery_test",
        ":local_segment_history_test",
        ":local_segment_lifecycle_test",
        ":local_segment_reader_test",
        ":local_segment_writer_test",
        ":local_store_test",
        ":metadata_history_test",
        ":metadata_journal_carry_test",
        ":metadata_journal_damage_test",
        ":metadata_journal_failure_test",
        ":metadata_journal_files_test",
        ":metadata_journal_quiet_test",
        ":metadata_journal_reclaim_test",
        ":metadata_journal_recovery_test",
        ":metadata_journal_snapshot_test",
        ":metadata_journal_test",
        ":shard_metadata_test",
        ":single_voter_test",
        ":storage_completion_test",
        ":storage_history_fuzz_cases_test",
        ":storage_recovery_fuzz_cases_test",
        ":wal_writer_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

# The store a fixed history leaves, the engine on the checked-in store image, and
# the journal's runs that its model allows.
test_suite(
    name = "storage_golden_tests",
    tags = ["manual"],
    tests = [
        ":engine_golden_test",
        ":journal_trace_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

# The engine at the writable bound with churn, and failed allocations swept through it.
test_suite(
    name = "storage_scale_tests",
    tags = ["manual"],
    tests = [
        ":engine_allocation_test",
        ":engine_churn_test",
        ":journal_history_allocation_test",
        ":local_engine_scale_test",
        ":shard_metadata_test",
    ],
    visibility = ["//src/storage/suites:__pkg__"],
)

kwaque_cc_library(
    name = "fuzz_reproduction",
    testonly = True,
    srcs = ["fuzz_reproduction.cc"],
    hdrs = ["fuzz_reproduction.h"],
    deps = [
        "//src/codec:sha256",
        "//src/observability:event",
        "//src/observability:event_log",
        "//src/runtime:error",
        "//src/simulation:event_trace",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "fuzz_cases",
    testonly = True,
    srcs = ["fuzz_cases.cc"],
    hdrs = [
        "fuzz_cases.h",
        "fuzz_network_cases.h",
    ],
    deps = [
        ":fake_file_model",
        ":fuzz_reproduction",
        ":network_oracle",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/codec:sha256",
        "//src/observability:event",
        "//src/observability:event_log",
        "//src/resource:workload_class",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:network",
        "//src/runtime:random",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing:seastar_fuzz",
        "//src/runtime/testing/contracts:cleanup",
        "//src/simulation:bandwidth",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fake_network",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/simulation:structured_event_sink",
        "@openssl",
        "@seastar",
    ],
)

kwaque_cc_binary(
    name = "fuzz_replay",
    testonly = True,
    srcs = ["fuzz_replay_main.cc"],
    deps = [
        ":fuzz_cases",
        ":fuzz_reproduction",
        "//src/runtime:error",
        "//src/runtime/testing:seastar_fuzz",
        "@openssl",
        "@seastar",
    ],
)

kwaque_cc_binary(
    name = "fuzz_semantic_canary",
    testonly = True,
    srcs = ["fuzz_semantic_canary_main.cc"],
    deps = [
        ":fuzz_cases",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_py_native_test(
    name = "fuzz_reproduction_test",
    timeout = "moderate",
    srcs = ["fuzz_reproduction_test.py"],
    data = [
        ":fuzz_replay",
        ":fuzz_semantic_canary",
    ],
    main = "fuzz_reproduction_test.py",
)

kwaque_cc_seastar_test(
    name = "fuzz_cases_test",
    srcs = ["fuzz_cases_test.cc"],
    cpu = 1,
    memory = "512MiB",
    deps = [
        ":fuzz_cases",
        ":fuzz_reproduction",
        "//src/observability:event",
        "//src/observability:event_codec",
        "//src/observability:event_log",
        "//src/runtime:error",
        "//src/simulation:event_trace",
        "//src/simulation:scheduler",
        "//src/simulation:structured_event_sink",
    ],
)

kwaque_cc_fuzz_test(
    name = "scheduler_fuzz",
    srcs = ["scheduler_fuzz.cc"],
    args = [
        "-max_len=16384",
        "-rss_limit_mb=1024",
    ],
    corpus = [
        "testdata/scheduler_fuzz_corpus/basic.script",
        "testdata/scheduler_fuzz_corpus/saturation.script",
    ],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [":fuzz_cases"],
)

kwaque_cc_seastar_test(
    name = "fuzz_file_cases_test",
    srcs = ["fuzz_file_cases_test.cc"],
    cpu = 1,
    memory = "512MiB",
    deps = [
        ":fuzz_cases",
        ":fuzz_reproduction",
        "//src/runtime:fault_api",
        "//src/simulation:event_trace",
    ],
)

kwaque_cc_seastar_test(
    name = "fuzz_network_cases_test",
    srcs = ["fuzz_network_cases_test.cc"],
    cpu = 1,
    memory = "512MiB",
    deps = [
        ":fuzz_cases",
        ":fuzz_reproduction",
        "//src/bytes:fragmented_buffer",
        "//src/runtime:error",
        "//src/runtime:network",
        "//src/simulation:event_trace",
        "//src/simulation:fake_network",
        "//src/simulation:scheduler",
    ],
)

kwaque_cc_fuzz_test(
    name = "fault_schedule_fuzz",
    srcs = ["fault_schedule_fuzz.cc"],
    args = [
        "-max_len=16384",
        "-rss_limit_mb=1024",
    ],
    corpus = [
        "testdata/fault_schedule_fuzz_corpus/saturation.script",
        "testdata/fault_schedule_fuzz_corpus/selectors.script",
    ],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [":fuzz_cases"],
)

kwaque_cc_fuzz_test(
    name = "fake_file_fuzz",
    srcs = ["fake_file_fuzz.cc"],
    args = [
        "-max_len=16384",
        "-rss_limit_mb=1024",
    ],
    corpus = [
        "testdata/fake_file_fuzz_corpus/bootstrap_crash.script",
        "testdata/fake_file_fuzz_corpus/history.script",
        "testdata/fake_file_fuzz_corpus/limits.script",
        "testdata/fake_file_fuzz_corpus/overlap.script",
        "testdata/fake_file_fuzz_corpus/read_corrupt.script",
        "testdata/fake_file_fuzz_corpus/read_error.script",
        "testdata/fake_file_fuzz_corpus/read_short.script",
        "testdata/fake_file_fuzz_corpus/resize_partial.script",
        "testdata/fake_file_fuzz_corpus/write_corrupt.script",
        "testdata/fake_file_fuzz_corpus/write_delay.script",
        "testdata/fake_file_fuzz_corpus/write_error.script",
        "testdata/fake_file_fuzz_corpus/write_parked.script",
        "testdata/fake_file_fuzz_corpus/write_redirect.script",
        "testdata/fake_file_fuzz_corpus/write_restart.script",
        "testdata/fake_file_fuzz_corpus/write_short.script",
        "testdata/fake_file_fuzz_corpus/write_torn.script",
    ],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [":fuzz_cases"],
)

kwaque_cc_fuzz_test(
    name = "fake_network_fuzz",
    srcs = ["fake_network_fuzz.cc"],
    args = [
        "-max_len=16384",
        "-rss_limit_mb=1024",
    ],
    corpus = [
        "testdata/fake_network_fuzz_corpus/clog_partition_heal.script",
        "testdata/fake_network_fuzz_corpus/fault_corrupt.script",
        "testdata/fake_network_fuzz_corpus/fault_delay.script",
        "testdata/fake_network_fuzz_corpus/fault_disconnect.script",
        "testdata/fake_network_fuzz_corpus/fault_drop.script",
        "testdata/fake_network_fuzz_corpus/fault_duplicate.script",
        "testdata/fake_network_fuzz_corpus/fault_error.script",
        "testdata/fake_network_fuzz_corpus/fault_parked.script",
        "testdata/fake_network_fuzz_corpus/fault_reorder.script",
        "testdata/fake_network_fuzz_corpus/fault_short.script",
        "testdata/fake_network_fuzz_corpus/flows_1.script",
        "testdata/fake_network_fuzz_corpus/flows_32.script",
        "testdata/fake_network_fuzz_corpus/flows_8.script",
        "testdata/fake_network_fuzz_corpus/flows_96.script",
        "testdata/fake_network_fuzz_corpus/flows_96_mixed.script",
        "testdata/fake_network_fuzz_corpus/flows_96_reorder.script",
        "testdata/fake_network_fuzz_corpus/partition_then_write.script",
    ],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [":fuzz_cases"],
)

kwaque_cc_fuzz_test(
    name = "signal_canary_fuzz",
    srcs = ["signal_canary_fuzz.cc"],
    args = [
        "-max_len=8",
        "-rss_limit_mb=256",
    ],
    corpus = ["testdata/signal_canary_fuzz_corpus/crash.script"],
    tags = [
        "manual",
        "resources:cpu:1",
        "resources:memory:256",
    ],
    deps = ["//src/runtime/testing:seastar_fuzz"],
)

kwaque_fuzz_signal_canary_test(
    name = "signal_canary_test",
    runner = ":signal_canary_fuzz_runner",
    seed = "testdata/signal_canary_fuzz_corpus/crash.script",
)

kwaque_cc_library(
    name = "fake_file_model",
    testonly = True,
    hdrs = ["fake_file_model.h"],
    deps = [
        "//src/runtime:random",
        "//src/simulation:deterministic_random",
    ],
)

kwaque_cc_library(
    name = "network_oracle",
    testonly = True,
    srcs = ["network_oracle.cc"],
    hdrs = ["network_oracle.h"],
    deps = [
        "//src/codec:sha256",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/simulation:deterministic_random",
        "@boost//:multiprecision",
    ],
)

kwaque_cc_test(
    name = "network_oracle_test",
    srcs = ["network_oracle_test.cc"],
    deps = [
        ":network_oracle",
        "//src/base",
        "//src/simulation:bandwidth",
        "//src/simulation:deterministic_random",
    ],
)

kwaque_cc_benchmark(
    name = "simulation_bench",
    srcs = [
        "fake_dns_bench.cc",
        "fake_file_bench.cc",
        "simulation_bench.cc",
    ],
    memory = "256MiB",
    deps = [
        ":network_oracle",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/runtime:dns",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:network",
        "//src/runtime/testing/contracts:network_contract",
        "//src/simulation:bandwidth",
        "//src/simulation:event_trace",
        "//src/simulation:fake_dns",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fake_network",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "scheduler_test",
    srcs = ["scheduler_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/base",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:time",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "scheduler_affinity_test",
    srcs = ["scheduler_affinity_test.cc"],
    cpu = 2,
    memory = "192MiB",
    deps = [
        "//src/base:invariant_test_support",
        "//src/simulation:scheduler_affinity_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "structured_event_sink_test",
    srcs = ["structured_event_sink_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/observability:event",
        "//src/observability:event_identity",
        "//src/observability:event_log",
        "//src/observability:event_sink_concept",
        "//src/simulation:structured_event_sink",
    ],
)

kwaque_cc_seastar_test(
    name = "simulation_metrics_test",
    srcs = ["simulation_metrics_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base:metric_schema",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_dns",
        "//src/simulation:fake_file",
        "//src/simulation:fake_network",
        "//src/simulation:fault_schedule",
        "//src/simulation:metrics",
        "//src/simulation:scheduler",
    ],
)

kwaque_cc_seastar_test(
    name = "deadlines_test",
    srcs = ["deadlines_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/runtime:time",
        "//src/runtime:waiting",
        "//src/simulation:alarm",
        "//src/simulation:environment",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
    ],
)

kwaque_cc_seastar_test(
    name = "virtual_shards_test",
    srcs = ["virtual_shards_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/observability:event",
        "//src/runtime:cross_shard",
        "//src/runtime:random",
        "//src/runtime:shard_affinity",
        "//src/runtime:time",
        "//src/runtime:waiting",
        "//src/simulation:deterministic_random",
        "//src/simulation:environment",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
    ],
)

kwaque_cc_seastar_gtest(
    name = "buggify_test",
    # Rates are measured over 2^20 seeds and keys.
    timeout = "moderate",
    srcs = ["buggify_test.cc"],
    deps = [
        "//src/runtime:buggify",
        "//src/runtime:random",
        "//src/simulation:buggify",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:scheduler",
    ],
)

kwaque_cc_library(
    name = "fuzz_marks",
    testonly = True,
    srcs = ["fuzz_marks.cc"],
    hdrs = ["fuzz_marks.h"],
    deps = [
        "//src/base:invariant",
        "//src/runtime:buggify",
        "//src/runtime:marks",
        "//src/simulation:buggify",
        "//src/simulation:marks",
    ],
)

kwaque_cc_seastar_gtest(
    name = "marks_test",
    srcs = ["marks_test.cc"],
    deps = [
        ":fuzz_marks",
        "//src/runtime:buggify",
        "//src/runtime:marks",
        "//src/simulation:buggify",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:marks",
        "//src/simulation:scheduler",
    ],
)

# The release-seam check's positive control (//bazel/packaging).
kwaque_cc_binary(
    name = "seam_control",
    testonly = True,
    srcs = ["seam_control.cc"],
    visibility = ["//bazel/packaging:__pkg__"],
    deps = [
        "//src/runtime:buggify",
        "//src/runtime:marks",
        "//src/simulation:buggify",
        "//src/simulation:deterministic_random",
    ],
)

kwaque_cc_seastar_test(
    name = "environment_test",
    srcs = ["environment_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/codec:sha256",
        "//src/observability:event",
        "//src/observability:event_log",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:buggify",
        "//src/runtime:dns",
        "//src/runtime:environment",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:marks",
        "//src/runtime:network",
        "//src/runtime/testing/contracts:environment_contract",
        "//src/runtime/testing/contracts:environment_lifecycle_contract",
        "//src/runtime/testing/contracts:simulation_environment_component",
        "//src/simulation:buggify",
        "//src/simulation:environment",
        "//src/simulation:environment_test_support",
        "//src/simulation:fake_dns",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "environment_replay_test",
    srcs = ["environment_replay_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/codec:sha256",
        "//src/observability:event",
        "//src/observability:event_codec",
        "//src/observability:event_log",
        "//src/runtime:dns",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:network",
        "//src/runtime/testing/contracts:environment_contract",
        "//src/runtime/testing/contracts:simulation_environment_component",
        "//src/simulation:environment",
        "//src/simulation:environment_test_support",
        "//src/simulation:event_trace",
        "//src/simulation:fake_dns",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "failure_probe_test",
    srcs = ["failure_probe_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:time",
        "//src/runtime/testing/failure_probe",
        "//src/runtime/testing/failure_probe:failure_probe_test_support",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:timer",
    ],
)

kwaque_cc_seastar_test(
    name = "virtual_time_test",
    srcs = ["virtual_time_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/runtime:time",
        "//src/simulation:scheduler",
        "//src/simulation:virtual_time",
        "//src/simulation:virtual_time_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "virtual_time_binding_test",
    srcs = ["virtual_time_binding_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/base:invariant_test_support",
        "//src/simulation:scheduler_affinity_test_support",
        "//src/simulation:virtual_time_invariant_test_support",
    ],
)

kwaque_cc_test(
    name = "virtual_time_death_test",
    srcs = ["virtual_time_death_test.cc"],
    deps = ["//src/simulation:virtual_time"],
)

kwaque_cc_seastar_test(
    name = "timer_test",
    srcs = ["timer_test.cc"],
    cpu = 1,
    memory = "192MiB",
    deps = [
        "//src/runtime:timer",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_test_support",
        "//src/simulation:timer",
        "//src/simulation:virtual_time",
    ],
)

kwaque_cc_test(
    name = "philox_kat_test",
    srcs = ["philox_kat_test.cc"],
    deps = ["//src/simulation:philox"],
)

kwaque_cc_test(
    name = "deterministic_random_test",
    srcs = ["deterministic_random_test.cc"],
    deps = [
        "//src/model:identity",
        "//src/model:identity_mint",
        "//src/simulation:deterministic_random",
        "//src/simulation:deterministic_random_test_support",
    ],
)

kwaque_cc_test(
    name = "event_trace_test",
    srcs = ["event_trace_test.cc"],
    deps = [
        "//src/base",
        "//src/codec:sha256",
        "//src/runtime:fault_api",
        "//src/simulation:event_trace",
    ],
)

kwaque_cc_test(
    name = "bandwidth_test",
    srcs = ["bandwidth_test.cc"],
    deps = [
        "//src/runtime:error",
        "//src/runtime:time",
        "//src/simulation:bandwidth",
    ],
)

kwaque_cc_seastar_test(
    name = "determinism_test",
    srcs = ["determinism_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/codec:sha256",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:scheduler",
        "//src/simulation:virtual_time",
    ],
)

kwaque_cc_seastar_test(
    name = "fault_schedule_test",
    srcs = ["fault_schedule_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/runtime:fault",
        "//src/runtime:random",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_file_test",
    srcs = ["fake_file_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_file_runtime_test",
    srcs = ["fake_file_runtime_test.cc"],
    cpu = 2,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:random",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing/contracts:file_system_contract",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/simulation/tests:fake_file_model",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_file_replay_test",
    srcs = ["fake_file_replay_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/bytes:fragmented_buffer",
        "//src/runtime:fault",
        "//src/runtime:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing/contracts:file_system_contract",
        "//src/simulation:event_trace",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_network_test",
    srcs = ["fake_network_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/runtime:network",
        "//src/runtime:random",
        "//src/runtime/testing/contracts:network_contract",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_network",
        "//src/simulation:fake_network_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/simulation/tests:network_oracle",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_network_affinity_test",
    srcs = ["fake_network_affinity_test.cc"],
    cpu = 2,
    memory = "256MiB",
    deps = [
        "//src/simulation:fake_dns",
        "//src/simulation:fake_network",
        "//src/simulation:scheduler",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_dns_test",
    srcs = ["fake_dns_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/runtime:dns",
        "//src/runtime:random",
        "//src/runtime/testing/contracts:dns_contract",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_dns",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "fake_file_persistence_test",
    srcs = ["fake_file_persistence_test.cc"],
    cpu = 1,
    memory = "256MiB",
    deps = [
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/runtime:fault",
        "//src/runtime:file",
        "//src/simulation:deterministic_random",
        "//src/simulation:event_trace",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/simulation:storage_fault_key",
    ],
)

kwaque_cc_seastar_test(
    name = "local_publication_test",
    srcs = ["local_publication_test.cc"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/codec:cooperative",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:fault",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler_driver",
        "//src/storage:device_latch",
        "//src/storage:device_placement",
        "//src/storage:local_paths",
        "//src/storage:local_publication",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_publication_contract",
    ],
)

kwaque_cc_library(
    name = "local_store_fixture",
    testonly = True,
    hdrs = ["local_store_fixture.h"],
    deps = [
        "//src/base",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime/testing:reactor_tasks",
        "//src/runtime/testing/contracts:shard_timer",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_store_contract",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "local_store_environment",
    testonly = True,
    hdrs = ["local_store_environment.h"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/resource:workload_class",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler",
        "//src/simulation:scheduler_driver",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_store_contract",
        "@boost//:test.so",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "engine_history_fixture",
    testonly = True,
    hdrs = ["engine_history_fixture.h"],
    deps = [
        ":local_store_fixture",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:local_store_config",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:local_store_contract",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "storage_recovery_fuzz_cases",
    testonly = True,
    srcs = ["storage_recovery_fuzz_cases.cc"],
    hdrs = ["storage_recovery_fuzz_cases.h"],
    deps = [
        ":engine_history_fixture",
        ":local_store_fixture",
        "//src/base:error",
        "//src/runtime:file",
        "//src/runtime/testing:fuzz_verdict",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
        "//src/storage/tests:engine_fixture_contract",
        "//src/storage/tests:local_store_contract",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_recovery_fuzz_cases_test",
    timeout = "moderate",
    srcs = ["storage_recovery_fuzz_cases_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"] + glob(["testdata/storage_recovery_fuzz_corpus/*.bin"]),
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":storage_recovery_fuzz_cases",
        "//src/base:error",
        "//src/storage/tests:engine_fixture_contract",
    ],
)

kwaque_cc_fuzz_test(
    name = "storage_recovery_fuzz",
    srcs = ["storage_recovery_fuzz.cc"],
    args = [
        "-max_len=4104",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/storage_recovery_fuzz_corpus/*.bin"]),
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":storage_recovery_fuzz_cases",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_library(
    name = "storage_history_fuzz_cases",
    testonly = True,
    srcs = ["storage_history_fuzz_cases.cc"],
    hdrs = ["storage_history_fuzz_cases.h"],
    deps = [
        ":engine_history_fixture",
        "//src/base:error",
        "//src/runtime/testing:fuzz_verdict",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_ledger",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "storage_history_fuzz_cases_test",
    timeout = "moderate",
    srcs = ["storage_history_fuzz_cases_test.cc"],
    data = glob(["testdata/storage_history_fuzz_corpus/*.bin"]),
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":storage_history_fuzz_cases",
        "//src/storage/tests:engine_history",
    ],
)

kwaque_cc_fuzz_test(
    name = "storage_history_fuzz",
    srcs = ["storage_history_fuzz.cc"],
    args = [
        "-max_len=264",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/storage_history_fuzz_corpus/*.bin"]),
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":storage_history_fuzz_cases",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_seastar_gtest(
    name = "engine_churn_test",
    timeout = "moderate",
    srcs = ["engine_churn_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":engine_history_fixture",
        "//src/base",
        "//src/runtime/testing:allocation_failures",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
    ],
)

kwaque_cc_seastar_gtest(
    name = "engine_allocation_test",
    # A round is one history over a store of its own.
    timeout = "long",
    srcs = ["engine_allocation_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":engine_history_fixture",
        "//src/runtime/testing:allocation_failures",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
    ],
)

# What the history tests that cut a history share.
kwaque_cc_library(
    name = "engine_history_sweep",
    testonly = True,
    hdrs = ["engine_history_sweep.h"],
    deps = [
        ":engine_history_fixture",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
        "@boost//:test.so",
        "@seastar",
    ],
)

# The histories cut at every change, and whole lives read back.
kwaque_cc_seastar_test(
    name = "engine_history_test",
    # Every crash sweep runs one store per cut.
    timeout = "long",
    srcs = ["engine_history_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":engine_history_fixture",
        ":engine_history_sweep",
        ":local_store_fixture",
        "//src/base",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

# The histories cut with their writes damaged, and their restarts crashed.
kwaque_cc_seastar_test(
    name = "engine_history_damage_test",
    # Every crash sweep runs one store per cut.
    timeout = "long",
    srcs = ["engine_history_damage_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":engine_history_fixture",
        ":engine_history_sweep",
        ":local_store_fixture",
        "//src/base",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

# The histories cut at the first start, the names, a removal and a wait.
kwaque_cc_seastar_test(
    name = "engine_history_start_test",
    # Every crash sweep runs one store per cut.
    timeout = "long",
    srcs = ["engine_history_start_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":engine_history_fixture",
        ":engine_history_sweep",
        ":local_store_fixture",
        "//src/base",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:local_paths",
        "//src/storage:local_store_config",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "engine_golden_test",
    srcs = ["engine_golden_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    deps = [
        ":engine_history_fixture",
        ":local_store_fixture",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/storage/tests:engine_fixture_contract",
        "//src/storage/tests:engine_history",
        "//src/storage/tests:engine_history_contract",
        "//src/storage/tests:engine_ledger",
        "//src/storage/tests:local_engine_contract",
        "//src/storage/tests:local_store_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_append_test",
    # Two sweeps run one store per cut.
    timeout = "long",
    srcs = ["local_append_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:recovery_successor_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_engine_test",
    # A crash sweep runs one store per cut.
    timeout = "long",
    srcs = ["local_engine_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/broker:storage_plan",
        "//src/resource:resource_config",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:fault_api",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
        "//src/storage:local_paths",
        "//src/storage:segment_lifecycle",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_append_contract",
        "//src/storage/tests:local_engine_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:wal_writer_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_engine_scale_test",
    # Hundreds of segments made, and a start over all of them, once for each
    # allocation of that start a sweep fails.
    timeout = "long",
    srcs = ["local_engine_scale_test.cc"],
    memory = "3GiB",
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/broker:storage_plan",
        "//src/bytes:allocation_profile",
        "//src/config:bootstrap_config",
        "//src/resource:resource_config",
        "//src/resource:workload_class",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:local_engine_fitting",
        "//src/storage/tests:engine_budgets",
        "//src/storage/tests:local_engine_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_recovery_test",
    timeout = "moderate",
    srcs = ["local_recovery_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_environment",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/resource:workload_class",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:log_tail_contract",
        "//src/storage/tests:recovery_contract",
        "//src/storage/tests:segment_scan_contract",
        "//src/storage/tests:wal_scan_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_segment_history_test",
    timeout = "moderate",
    srcs = ["local_segment_history_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_environment",
        "//src/base",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:environment",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
        "//src/storage/tests:local_installation_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:segment_qualification_contract",
        "//src/storage/tests:segment_writer_contract",
        "//src/storage/tests:sparse_index_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_segment_lifecycle_test",
    timeout = "long",
    srcs = ["local_segment_lifecycle_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":local_store_fixture",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime:stall_watch",
        "//src/simulation:environment",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage:footer_format",
        "//src/storage:idle_probe",
        "//src/storage:local_paths",
        "//src/storage:local_segment",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:segment_lifecycle_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_segment_reader_test",
    timeout = "moderate",
    srcs = ["local_segment_reader_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_environment",
        "//src/base",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:segment_reader_contract",
        "//src/storage/tests:sparse_index_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_segment_writer_test",
    timeout = "moderate",
    srcs = ["local_segment_writer_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_environment",
        "//src/base",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:virtual_time",
        "//src/storage/tests:local_installation_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:segment_qualification_contract",
        "//src/storage/tests:segment_writer_contract",
    ],
)

kwaque_cc_seastar_test(
    name = "local_store_test",
    timeout = "moderate",
    srcs = ["local_store_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    tags = ["simulated_storage"],
    deps = [
        ":local_store_environment",
        "//src/base",
        "//src/bytes:allocation_profile",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/simulation:environment",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/storage/tests:local_installation_contract",
        "//src/storage/tests:local_qualification_contract",
        "//src/storage/tests:local_reader_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:local_store_walks",
    ],
)

kwaque_cc_library(
    name = "journal_simulation",
    testonly = True,
    hdrs = ["journal_simulation.h"],
    deps = [
        ":local_store_fixture",
        "//src/base",
        "//src/raft/tests:journal_contract",
        "//src/resource:resource_manager",
        "//src/runtime:deadline_wheel",
        "//src/runtime:deadlines",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_position",
        "//src/runtime:time",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/storage:local_types",
        "@boost//:test.so",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "journal_stage",
    testonly = True,
    hdrs = ["journal_stage.h"],
    deps = [
        ":journal_simulation",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/raft:group_log",
        "//src/raft:group_snapshots",
        "//src/raft:journal",
        "//src/raft:journal_creation",
        "//src/raft:journal_files",
        "//src/raft:journal_reclaim",
        "//src/raft:single_voter",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_machine",
        "//src/runtime:error",
        "//src/runtime:first_failure",
        "//src/simulation:fake_file",
        "@boost//:test.so",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "shard_metadata_store",
    testonly = True,
    hdrs = ["shard_metadata_store.h"],
    deps = [
        ":journal_simulation",
        "//src/base",
        "//src/base:readiness",
        "//src/broker:metadata_start",
        "//src/broker:pressure_episodes",
        "//src/broker:shard_metadata",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/metadata:apply",
        "//src/metadata:producer_expiry",
        "//src/metadata:service",
        "//src/model:identity",
        "//src/model:topic_policy",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft/tests:journal_contract",
        "//src/resource:workload_class",
        "//src/runtime:cross_shard",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime:time",
        "//src/simulation:fake_file",
        "//src/storage:device_latch",
        "//src/storage:local_paths",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "@seastar",
    ],
)

kwaque_cc_library(
    name = "metadata_plane",
    testonly = True,
    hdrs = ["metadata_plane.h"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/broker:metadata_event",
        "//src/broker:metadata_start",
        "//src/broker:pressure_episodes",
        "//src/broker:shard_metadata",
        "//src/codec:cooperative",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:service",
        "//src/model:identity",
        "//src/model:topic_policy",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/raft:journal_types",
        "//src/raft/tests:journal_contract",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime:time",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/simulation:shard_set",
        "//src/simulation:virtual_shard",
        "//src/storage:device_latch",
        "//src/storage:local_paths",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
        "//src/storage/tests:engine_budgets",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_proposer_test",
    timeout = "moderate",
    srcs = ["metadata_proposer_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        ":shard_metadata_store",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:range_fixture",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:topic_state",
        "//src/raft:group_log",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_pages",
        "//src/raft:snapshot_source",
        "//src/raft/tests:journal_contract",
        "//src/runtime:error",
        "//src/runtime:time",
        "//src/runtime/testing:allocation_failures",
        "//src/storage:format_context",
        "//src/storage:local_paths",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_service_test",
    timeout = "moderate",
    srcs = ["metadata_service_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":metadata_plane",
        "//src/base",
        "//src/metadata:alteration",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:commands_next",
        "//src/metadata:metrics",
        "//src/metadata:objects",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata:state_account",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:range_fixture",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:metadata_group",
        "//src/model:outcome",
        "//src/model:topic_name",
        "//src/model:topic_policy",
        "//src/model:topic_state",
        "//src/runtime:deadlines",
        "//src/runtime:time",
        "//src/runtime/testing:allocation_failures",
    ],
)

kwaque_cc_test(
    name = "served_time_test",
    srcs = ["served_time_test.cc"],
    deps = [
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/model:identity",
        "//src/model:position",
        "//src/model:served_time",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/runtime:time",
        "//src/storage:format_context",
        "//src/storage:retention",
    ],
)

# One shard's metadata as the broker composes it: made, judged, served and
# closed.
kwaque_cc_seastar_test(
    name = "shard_metadata_test",
    timeout = "moderate",
    srcs = ["shard_metadata_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        ":shard_metadata_store",
        "//src/base",
        "//src/base:error",
        "//src/broker:log_capture_test_support",
        "//src/broker:metadata_start",
        "//src/broker:shard_metadata",
        "//src/broker:start_verdict",
        "//src/bytes:fragmented_buffer",
        "//src/codec:xxh3",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:served_time",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_pages",
        "//src/raft:snapshot_source",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_machine",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:time",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/storage:local_paths",
        "//src/storage:workload_budget",
    ],
)

kwaque_cc_seastar_test(
    name = "shard_metadata_producers_test",
    timeout = "moderate",
    srcs = ["shard_metadata_producers_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":shard_metadata_store",
        "//src/base",
        "//src/base:error",
        "//src/broker:metadata_event",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/metadata:producer_expiry",
        "//src/metadata:proposer",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:range_fixture",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:vnode",
        "//src/observability:event",
        "//src/raft:journal_types",
        "//src/raft/tests:journal_contract",
        "//src/resource:workload_class",
        "//src/runtime:error",
        "//src/runtime:time",
    ],
)

kwaque_cc_seastar_test(
    name = "shard_metadata_topics_test",
    timeout = "moderate",
    srcs = ["shard_metadata_topics_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":shard_metadata_store",
        "//src/base",
        "//src/broker:metadata_start",
        "//src/broker:start_verdict",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:range_fixture",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:position",
        "//src/model:topic_policy",
        "//src/model:topic_state",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:snapshot_pages",
        "//src/raft:snapshot_source",
        "//src/raft/tests:journal_contract",
        "//src/runtime:file",
        "//src/runtime:time",
        "//src/storage:local_paths",
    ],
)

kwaque_cc_library(
    name = "journal_history_run",
    testonly = True,
    srcs = ["journal_history_run.cc"],
    hdrs = ["journal_history_run.h"],
    implementation_deps = [
        "//src/codec:limits",
        "//src/runtime:first_failure",
        "//src/simulation:fake_file_test_support",
    ],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/codec:digest",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_history",
        "//src/runtime:fault_api",
        "//src/runtime:file_error",
        "//src/simulation:fake_file",
        "//src/simulation:scheduler_driver",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "single_voter_test",
    timeout = "moderate",
    srcs = ["single_voter_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        "//src/base",
        "//src/model:outcome",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft/tests:journal_contract",
        "//src/runtime:error",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
    ],
)

kwaque_cc_library(
    name = "journal_trace",
    testonly = True,
    srcs = ["journal_trace.cc"],
    hdrs = ["journal_trace.h"],
    deps = [
        ":journal_simulation",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft/tests:journal_contract",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "journal_trace_test",
    timeout = "moderate",
    srcs = ["journal_trace_test.cc"],
    data = ["//specs/journal:traces"],
    # Seastar keeps the macro that shuffles its tasks to its own files.
    local_defines = select({
        "@seastar//:with_shuffle_task_queue": ["KWAQUE_SHUFFLED_TASKS"],
        "@seastar//:with_shuffle_task_queue_auto": ["KWAQUE_SHUFFLED_TASKS"],
        "//conditions:default": [],
    }),
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":journal_trace",
        "//src/base",
        "//src/base:error",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_format",
        "//src/raft/tests:journal_contract",
        "//src/runtime:file_position",
        "//src/simulation:fake_file",
    ],
)

kwaque_cc_seastar_test(
    name = "journal_history_test",
    timeout = "long",
    srcs = ["journal_history_test.cc"],
    data = glob(["testdata/journal_history_fuzz_corpus/*.bin"]),
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_history_run",
        ":journal_simulation",
        "//src/raft/tests:journal_history",
        "//src/runtime/testing:allocation_failures",
    ],
)

kwaque_cc_seastar_test(
    name = "journal_history_allocation_test",
    timeout = "long",
    srcs = ["journal_history_allocation_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_history_run",
        "//src/raft/tests:journal_history",
        "//src/runtime/testing:allocation_failures",
    ],
)

kwaque_cc_seastar_gtest(
    name = "metadata_checker_test",
    srcs = ["metadata_checker_test.cc"],
    memory = "256MiB",
    deps = [
        ":metadata_checker",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:objects",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:state_fixture",
        "//src/model:identity",
        "//src/model:metadata_group",
        "//src/model:outcome",
        "//src/model:served_time",
        "//src/model:topic_state",
    ],
)

kwaque_cc_library(
    name = "metadata_checker",
    testonly = True,
    srcs = ["metadata_checker.cc"],
    hdrs = ["metadata_checker.h"],
    deps = [
        "//src/metadata:alteration",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:objects",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata/tests:state_model",
        "//src/model:identity",
        "//src/model:outcome",
        "//src/model:topic_policy",
        "//src/model:topic_state",
    ],
)

kwaque_cc_library(
    name = "metadata_history_run",
    testonly = True,
    srcs = ["metadata_history_run.cc"],
    hdrs = ["metadata_history_run.h"],
    deps = [
        ":metadata_checker",
        ":metadata_plane",
        "//src/base",
        "//src/metadata:alteration",
        "//src/metadata:capacity",
        "//src/metadata:commands",
        "//src/metadata:commands_next",
        "//src/metadata:examine",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/metadata:proposer",
        "//src/metadata:service",
        "//src/metadata:state_account",
        "//src/metadata/tests:group_fixture",
        "//src/metadata/tests:range_fixture",
        "//src/metadata/tests:state_fixture",
        "//src/metadata/tests:state_model",
        "//src/model:epoch",
        "//src/model:identity",
        "//src/model:metadata_group",
        "//src/model:outcome",
        "//src/model:topic_name",
        "//src/model:topic_policy",
        "//src/model:vnode",
        "//src/raft:group_log",
        "//src/raft:group_snapshots",
        "//src/raft:snapshot_source",
        "//src/raft/tests:journal_contract",
        "//src/runtime:time",
        "//src/runtime:waiting",
        "//src/simulation:scheduler_driver",
        "//src/storage/tests:engine_history",
        "@seastar",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_history_test",
    timeout = "long",
    srcs = ["metadata_history_test.cc"],
    data = glob(["testdata/metadata_history_fuzz_corpus/*.bin"]),
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":metadata_history_run",
        "//src/metadata/tests:group_fixture",
        "//src/runtime/testing:allocation_failures",
        "//src/storage/tests:engine_history",
    ],
)

kwaque_cc_library(
    name = "journal_stage_run",
    testonly = True,
    srcs = ["journal_stage_run.cc"],
    hdrs = ["journal_stage_run.h"],
    implementation_deps = ["//src/runtime:file_position"],
    deps = [
        ":journal_simulation",
        ":journal_stage",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_machine",
        "//src/runtime:file",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "journal_stage_history_test",
    timeout = "long",
    srcs = ["journal_stage_history_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":journal_stage_run",
        "//src/runtime/testing:allocation_failures",
    ],
)

kwaque_cc_fuzz_test(
    name = "journal_stage_fuzz",
    srcs = ["journal_stage_fuzz.cc"],
    args = [
        "-max_len=200",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/journal_stage_fuzz_corpus/*.bin"]),
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":journal_stage_run",
        "//src/runtime/testing:fuzz_verdict",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_fuzz_test(
    name = "metadata_history_fuzz",
    srcs = ["metadata_history_fuzz.cc"],
    args = [
        "-max_len=200",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/metadata_history_fuzz_corpus/*.bin"]),
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":metadata_history_run",
        "//src/runtime/testing:fuzz_verdict",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_fuzz_test(
    name = "journal_history_fuzz",
    srcs = ["journal_history_fuzz.cc"],
    args = [
        "-max_len=200",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/journal_history_fuzz_corpus/*.bin"]),
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":journal_history_run",
        "//src/raft/tests:journal_history",
        "//src/runtime/testing:fuzz_verdict",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_library(
    name = "journal_recovery_fuzz_cases",
    testonly = True,
    srcs = ["journal_recovery_fuzz_cases.cc"],
    hdrs = ["journal_recovery_fuzz_cases.h"],
    deps = [
        ":journal_simulation",
        "//src/base",
        "//src/codec/tests:envelope_test_fixture",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/runtime/testing:fuzz_verdict",
        "//src/simulation:scheduler_driver",
    ],
)

kwaque_cc_seastar_test(
    name = "journal_recovery_fuzz_cases_test",
    timeout = "moderate",
    srcs = ["journal_recovery_fuzz_cases_test.cc"],
    data = glob(["testdata/journal_recovery_fuzz_corpus/*.bin"]),
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [":journal_recovery_fuzz_cases"],
)

kwaque_cc_fuzz_test(
    name = "journal_recovery_fuzz",
    srcs = ["journal_recovery_fuzz.cc"],
    args = [
        "-max_len=256",
        "-rss_limit_mb=1024",
    ],
    corpus = glob(["testdata/journal_recovery_fuzz_corpus/*.bin"]),
    tags = [
        "fuzz-campaign",
        "resources:cpu:1",
        "resources:memory:1024",
    ],
    deps = [
        ":journal_recovery_fuzz_cases",
        "//src/runtime/testing:seastar_fuzz",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_files_test",
    timeout = "long",
    srcs = ["metadata_journal_files_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/runtime:fault_api",
        "//src/runtime:time",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_failure_test",
    timeout = "moderate",
    srcs = ["metadata_journal_failure_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft/tests:journal_contract",
        "//src/runtime:error",
        "//src/runtime:fault_api",
        "//src/runtime:first_failure",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/storage:device_placement",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_carry_test",
    timeout = "moderate",
    srcs = ["metadata_journal_carry_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/simulation:fake_file",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_damage_test",
    timeout = "moderate",
    srcs = ["metadata_journal_damage_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:limits",
        "//src/codec/tests:envelope_test_fixture",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/runtime:fault_api",
        "//src/runtime:file_position",
        "//src/simulation:fake_file",
        "//src/simulation:fault_schedule",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_quiet_test",
    timeout = "moderate",
    srcs = ["metadata_journal_quiet_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/runtime:fault_api",
        "//src/runtime:file_error",
        "//src/simulation:fake_file",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_reclaim_test",
    timeout = "moderate",
    srcs = ["metadata_journal_reclaim_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":journal_stage",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/raft:group_log",
        "//src/raft:group_snapshots",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_reclaim",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_machine",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_recovery_test",
    timeout = "moderate",
    srcs = ["metadata_journal_recovery_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/bytes:fragmented_buffer",
        "//src/bytes:fragmented_buffer_builder",
        "//src/codec:limits",
        "//src/codec/tests:envelope_test_fixture",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft/tests:journal_contract",
        "//src/runtime:fault_api",
        "//src/simulation:fake_file",
        "//src/simulation:fault_schedule",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_snapshot_test",
    timeout = "moderate",
    srcs = ["metadata_journal_snapshot_test.cc"],
    memory = "512MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":journal_stage",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/raft:group_log",
        "//src/raft:group_snapshots",
        "//src/raft:journal",
        "//src/raft:journal_files",
        "//src/raft:journal_recovery",
        "//src/raft:snapshot_format",
        "//src/raft:snapshot_source",
        "//src/raft/tests:journal_contract",
        "//src/raft/tests:journal_machine",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_error",
        "//src/runtime:file_position",
        "//src/runtime/testing:allocation_failures",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
    ],
)

kwaque_cc_seastar_test(
    name = "metadata_journal_test",
    timeout = "moderate",
    srcs = ["metadata_journal_test.cc"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        ":journal_simulation",
        ":local_store_fixture",
        "//src/base",
        "//src/base:error",
        "//src/codec:cooperative",
        "//src/codec:limits",
        "//src/raft:group_log",
        "//src/raft:journal",
        "//src/raft:journal_charge",
        "//src/raft:journal_files",
        "//src/raft:journal_format",
        "//src/raft:journal_recovery",
        "//src/raft:journal_types",
        "//src/raft/tests:journal_contract",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:deadlines",
        "//src/runtime:error",
        "//src/runtime:fault",
        "//src/runtime:fault_api",
        "//src/runtime:file",
        "//src/runtime:file_position",
        "//src/runtime:time",
        "//src/runtime/testing:allocation_failures",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:scheduler_driver",
        "//src/storage:device_latch",
        "//src/storage:local_types",
        "//src/storage:workload_budget",
    ],
)

kwaque_cc_seastar_test(
    name = "wal_writer_test",
    timeout = "long",
    srcs = ["wal_writer_test.cc"],
    data = ["//src/storage/tests:local_metadata_fixture_data"],
    memory = "256MiB",
    tags = ["simulated_storage"],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:allocation_profile",
        "//src/codec:cooperative",
        "//src/codec:xxh3",
        "//src/resource:resource_manager",
        "//src/resource:workload_class",
        "//src/runtime:fault",
        "//src/runtime:file",
        "//src/runtime:first_failure",
        "//src/runtime/testing:reactor_tasks",
        "//src/simulation:environment",
        "//src/simulation:fake_file",
        "//src/simulation:fake_file_test_support",
        "//src/simulation:fault_schedule",
        "//src/simulation:scheduler_driver",
        "//src/simulation:virtual_time",
        "//src/storage:local_control",
        "//src/storage:local_id_allocator",
        "//src/storage:local_metadata_file",
        "//src/storage:local_paths",
        "//src/storage:local_store_bootstrap",
        "//src/storage:local_store_config",
        "//src/storage:local_store_inspection",
        "//src/storage:wal_group",
        "//src/storage:wal_writer",
        "//src/storage:workload_budget",
        "//src/storage/tests:local_installation_contract",
        "//src/storage/tests:local_store_contract",
        "//src/storage/tests:wal_append_contract",
        "//src/storage/tests:wal_commit_lifecycle_contract",
        "//src/storage/tests:wal_commit_qualification_contract",
        "//src/storage/tests:wal_durability_contract",
        "//src/storage/tests:wal_group_commit_contract",
        "//src/storage/tests:wal_lifecycle_contract",
        "//src/storage/tests:wal_qualification_contract",
        "//src/storage/tests:wal_rotation_contract",
        "//src/storage/tests:wal_survival_oracle",
        "//src/storage/tests:wal_writer_contract",
    ],
)
