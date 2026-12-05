#pragma once

#include <seastar/util/log.hh>

// Loggers are defined at namespace scope, one per package that logs, named
// "kwaque-<package>".
// A library that defines a logger sets linkstatic, or the logger outlives
// Seastar's registry at exit.
namespace kwaque::log {

[[nodiscard]] seastar::logger& broker();

} // namespace kwaque::log
