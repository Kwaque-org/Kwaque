load("@rules_python//python:defs.bzl", "py_library")
load("//bazel:test.bzl", "kwaque_py_native_test")

package(default_visibility = ["//visibility:private"])

_COMMON_DATA = [
    "//conf:kwaque_config",
    "//src/broker:kwaque",
]

_COMMON_ARGS = [
    "$(rootpath //src/broker:kwaque)",
    "$(rootpath //conf:kwaque_config)",
]

_COMMON_TAGS = [
    "requires-network",
    "resources:cpu:1",
    "resources:memory:512",
    "smoke",
]

py_library(
    name = "broker_test_support",
    srcs = ["broker_test_support.py"],
    visibility = [
        "//bazel/packaging:__pkg__",
        "//src/broker:__pkg__",
    ],
    deps = ["//bazel:native_test_environment"],
)

kwaque_py_native_test(
    name = "resource_memory_smoke_test",
    timeout = "moderate",
    srcs = ["resource_memory_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "resource_memory_smoke_test.py",
    tags = [
        "requires-network",
        "resources:cpu:2",
        "resources:memory:1024",
        "smoke",
    ],
    deps = [":broker_test_support"],
)

# Each broker listens on its own leased loopback address, so these tests share
# the host network without port races and need not run exclusively.
[
    kwaque_py_native_test(
        name = test_name,
        timeout = "short",
        srcs = [test_name + ".py"],
        args = _COMMON_ARGS,
        data = _COMMON_DATA,
        main = test_name + ".py",
        tags = _COMMON_TAGS,
        deps = [":broker_test_support"],
    )
    for test_name in [
        "broker_smoke_test",
        "pid_file_smoke_test",
        "service_manager_smoke_test",
        "sigint_smoke_test",
        "start_rollback_smoke_test",
        "startup_failure_smoke_test",
        "storage_plan_smoke_test",
    ]
]

# A store made for each case, each started again after it was damaged.
kwaque_py_native_test(
    name = "damage_marker_smoke_test",
    timeout = "moderate",
    srcs = ["damage_marker_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "damage_marker_smoke_test.py",
    tags = _COMMON_TAGS,
    deps = [":broker_test_support"],
)

# Some forty starts and commands over stores of two to four devices.
kwaque_py_native_test(
    name = "storage_devices_smoke_test",
    timeout = "moderate",
    srcs = ["storage_devices_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "storage_devices_smoke_test.py",
    tags = _COMMON_TAGS,
    deps = [":broker_test_support"],
)

# The metadata journals of a store on two shards, over some forty starts and
# commands.
kwaque_py_native_test(
    name = "metadata_journal_smoke_test",
    timeout = "moderate",
    srcs = ["metadata_journal_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "metadata_journal_smoke_test.py",
    tags = [
        "requires-network",
        "resources:cpu:2",
        "resources:memory:1024",
        "smoke",
    ],
    deps = [":broker_test_support"],
)

# A first start on a control device too small for the WAL: the largest WAL of a
# few shards against the test filesystem, refused before anything is filled.
kwaque_py_native_test(
    name = "wal_ceiling_smoke_test",
    timeout = "moderate",
    srcs = ["wal_ceiling_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "wal_ceiling_smoke_test.py",
    tags = [
        "requires-network",
        "resources:cpu:8",
        "resources:memory:4096",
        "smoke",
    ],
    deps = [":broker_test_support"],
)

# The committed example names the one endpoint 127.0.0.1:7825, so its runs take
# the committed_admin_endpoint resource (.bazelrc) and run one at a time. Its
# first start zero-writes the example's eight 128 MiB WAL files, which the
# readiness wait allows 120 s for.
kwaque_py_native_test(
    name = "default_config_smoke_test",
    timeout = "moderate",
    srcs = ["default_config_smoke_test.py"],
    args = _COMMON_ARGS,
    data = _COMMON_DATA,
    main = "default_config_smoke_test.py",
    tags = _COMMON_TAGS + ["resources:committed_admin_endpoint:1"],
    deps = [":broker_test_support"],
)
