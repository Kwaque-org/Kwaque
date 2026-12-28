#pragma once

#include "src/base/error.h"
#include "src/runtime/error.h"

#include <expected>

namespace kwaque::raft {
// An operation of the journal's that ended with `code`.
[[nodiscard]] inline std::unexpected<runtime::operation_error>
refused(errc code) noexcept {
    return runtime::failure(
      runtime::operation_error{code, runtime::operation_kind::journal});
}
} // namespace kwaque::raft
