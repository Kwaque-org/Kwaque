#pragma once

#include <seastar/core/future.hh>

#include <string_view>

namespace kwaque::broker {

// Opens, flushes and closes the directory, closing it after a failed flush
// too, and throws the first failure. seastar::sync_directory drops its close
// error.
[[nodiscard]] seastar::future<> sync_directory_checked(std::string_view path);

} // namespace kwaque::broker
