#include "src/base/invariant.h"

#include "src/base/fixed_text.h"

#if defined(KWAQUE_INVARIANT_TEST_OBSERVER) && KWAQUE_INVARIANT_TEST_OBSERVER
#include "src/base/invariant_test_observer.h"
#endif

#include <cerrno>
#include <cstdlib>
#include <unistd.h>

namespace kwaque {

namespace {

using diagnostic_text = fixed_text<max_invariant_diagnostic_size>;

std::string_view basename(std::string_view path) noexcept {
    const auto separator = path.find_last_of("/\\");
    return separator == std::string_view::npos ? path
                                               : path.substr(separator + 1);
}

void write_diagnostic(std::string_view message) noexcept {
    while (!message.empty()) {
        const auto written = ::write(
          STDERR_FILENO, message.data(), message.size());
        if (written < 0 && errno == EINTR) {
            continue;
        }
        if (written <= 0) {
            return;
        }
        message.remove_prefix(static_cast<std::size_t>(written));
    }
}

diagnostic_text format_violation(
  invariant_id id,
  std::string_view expression,
  std::string_view context,
  const std::source_location& location) noexcept {
    diagnostic_text output;
    output.append("kwaque invariant violation id=");
    output.append_escaped(
      id.valid() ? id.value() : std::string_view{"INVALID"},
      invariant_id::max_size);
    output.append(" expression=");
    output.append_escaped(expression, max_invariant_expression_size);
    output.append(" context=");
    output.append_escaped(context, max_invariant_context_size);
    output.append(" source=");
    output.append_escaped(basename(location.file_name()), 96);
    output.append(':');
    output.append_number(location.line());
    return output;
}

#if defined(KWAQUE_INVARIANT_TEST_OBSERVER) && KWAQUE_INVARIANT_TEST_OBSERVER
thread_local testing::invariant_observer current_observer = nullptr;
#endif

} // namespace

[[gnu::cold]] [[noreturn]] void invariant_failed(
  const invariant_id& id,
  std::string_view expression,
  std::string_view context,
  std::source_location location) {
    const auto diagnostic = format_violation(id, expression, context, location);

#if defined(KWAQUE_INVARIANT_TEST_OBSERVER) && KWAQUE_INVARIANT_TEST_OBSERVER
    if (current_observer != nullptr) {
        current_observer(diagnostic.view());
    }
#endif

    write_diagnostic(diagnostic.view());
    write_diagnostic("\n");
    std::abort();
}

#if defined(KWAQUE_INVARIANT_TEST_OBSERVER) && KWAQUE_INVARIANT_TEST_OBSERVER
namespace testing {

scoped_invariant_observer::scoped_invariant_observer(
  invariant_observer observer) noexcept
  : previous_(current_observer) {
    current_observer = observer;
}

scoped_invariant_observer::~scoped_invariant_observer() {
    current_observer = previous_;
}

} // namespace testing
#endif

} // namespace kwaque
