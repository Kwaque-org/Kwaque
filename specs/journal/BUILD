package(default_visibility = ["//visibility:private"])

filegroup(
    name = "model",
    srcs = ["cases.json"] + glob([
        "*.tla",
        "traces/*.tla",
    ]),
    visibility = ["//tools:__pkg__"],
)

# Runs of the journal's code, which it must still make and the model allow.
filegroup(
    name = "traces",
    srcs = glob(["traces/*.tla"]),
    visibility = ["//src/simulation/tests:__pkg__"],
)
