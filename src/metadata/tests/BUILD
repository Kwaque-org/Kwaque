load("//bazel:test.bzl", "kwaque_cc_test")

package(default_visibility = ["//visibility:private"])

kwaque_cc_test(
    name = "commands_test",
    srcs = ["commands_test.cc"],
    data = ["//src/raft/tests:journal_fixture_data"],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/codec:error",
        "//src/codec/tests:format_fixture",
        "//src/metadata:apply",
        "//src/metadata:commands",
        "//src/metadata:objects",
        "//src/model:identity",
        "//src/runtime:time",
    ],
)

kwaque_cc_test(
    name = "group_machine_test",
    srcs = ["group_machine_test.cc"],
    deps = [
        "//src/base",
        "//src/base:error",
        "//src/bytes:fragmented_buffer",
        "//src/metadata:commands",
        "//src/metadata:group_machine",
        "//src/metadata:objects",
        "//src/model:identity",
        "//src/raft:journal_types",
        "//src/raft:single_voter",
        "//src/raft:snapshot_source",
        "//src/runtime:time",
    ],
)
