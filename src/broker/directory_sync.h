#pragma once

#include <seastar/core/future.hh>

#include <filesystem>
#include <string_view>
#include <vector>

namespace kwaque::broker {

// Opens, flushes and closes the directory, closing it after a failed flush
// too, and throws the first failure. seastar::sync_directory drops its close
// error.
[[nodiscard]] seastar::future<> sync_directory_checked(std::string_view path);

// Makes each part of `path` that is missing, outermost first and private to
// its owner, and syncs the directory it is in, so that it survives a crash of
// the host. `made` gains each one as it is made.
[[nodiscard]] seastar::future<> make_directories(
  std::filesystem::path path, std::vector<std::filesystem::path>& made);

} // namespace kwaque::broker
