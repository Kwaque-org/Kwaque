package(default_visibility = ["//visibility:private"])

# The guides the broker's own tests hold to its contracts.
exports_files(
    [
        "installation.md",
        "operations.md",
    ],
    visibility = ["//src/broker:__pkg__"],
)

exports_files(
    ["configuration.md"],
    visibility = [
        "//src/broker:__pkg__",
        "//src/config:__pkg__",
    ],
)

# The guides shipped in the release package under docs/.
filegroup(
    name = "package_docs",
    srcs = [
        "configuration.md",
        "development.md",
        "getting-started.md",
        "installation.md",
        "operations.md",
        "protocol.md",
        "troubleshooting.md",
    ],
    visibility = ["//bazel/packaging:__pkg__"],
)
