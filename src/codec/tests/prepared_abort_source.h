#pragma once

#include <seastar/core/abort_source.hh>

#include <exception>

namespace kwaque::codec::testing {

// Prepares cancellation's exception up front, so requesting abort allocates
// nothing; the native source evaluates its default exception even when one is
// supplied.
class prepared_abort_source final : public seastar::abort_source {
public:
    prepared_abort_source()
      : exception_(
          std::make_exception_ptr(seastar::abort_requested_exception{})) {}

    std::exception_ptr get_default_exception() const noexcept final {
        return exception_;
    }

private:
    std::exception_ptr exception_;
};

} // namespace kwaque::codec::testing
