#include "src/broker/directory_sync.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/file.hh>
#include <seastar/core/seastar.hh>

#include <exception>
#include <ranges>

namespace kwaque::broker {

seastar::future<> sync_directory_checked(std::string_view path) {
    auto directory = co_await seastar::open_directory(path);
    std::exception_ptr failure;
    try {
        co_await directory.flush();
    } catch (...) {
        failure = std::current_exception();
    }
    try {
        co_await directory.close_checked();
    } catch (...) {
        if (!failure) failure = std::current_exception();
    }
    if (failure) std::rethrow_exception(failure);
}

seastar::future<> make_directories(
  std::filesystem::path path, std::vector<std::filesystem::path>& made) {
    path = std::filesystem::absolute(path).lexically_normal();
    if (!path.has_filename()) path = path.parent_path();
    std::vector<std::filesystem::path> missing;
    for (auto at = path; at != at.root_path(); at = at.parent_path()) {
        if (co_await seastar::file_exists(at.native())) break;
        missing.push_back(at);
    }
    for (const auto& next : std::views::reverse(missing)) {
        co_await seastar::make_directory(
          next.native(), seastar::file_permissions::user_permissions);
        made.push_back(next);
        co_await sync_directory_checked(next.parent_path().native());
    }
}

} // namespace kwaque::broker
