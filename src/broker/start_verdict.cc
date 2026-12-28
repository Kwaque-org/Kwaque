#include "src/broker/start_verdict.h"

#include "src/base/error.h"
#include "src/runtime/file_error.h"
#include "src/storage/device_placement.h"
#include "src/storage/local_store_config.h"

namespace kwaque::broker {

start_verdict start_error_action(
  const runtime::operation_error& error, start_call at) noexcept {
    const auto code = error.code();
    if (code == errc::invariant_violation)
        return {start_action::end_defect, start_reason::start};
    const auto detail = runtime::file_detail(error).value_or(
      runtime::file_failure_detail::unknown);
    // Permission refused is an operator's to grant, a read-only device's own
    // failure apart, whose detail says it failed the device.
    if (
      detail == runtime::file_failure_detail::permission
      || (code == errc::permission_denied && detail == runtime::file_failure_detail::unknown))
        return {start_action::not_configured, start_reason::permission};
    // A device that failed or is gone says nothing of what the store holds,
    // whatever code its failure came with: this is asked before any code is.
    if (storage::fails_device(error))
        return {start_action::end_device, start_reason::device};
    if (detail == runtime::file_failure_detail::descriptor_limit)
        return {start_action::end_device, start_reason::descriptors};
    if (storage::refuses_space(error))
        return {start_action::not_configured, start_reason::space};
    switch (at) {
    case start_call::root:
    case start_call::mount_marker:
    case start_call::lock:
    case start_call::probe:
        switch (code) {
        case errc::not_found:
        case errc::wrong_context:
        case errc::is_a_directory:
        case errc::not_a_directory:
        case errc::invalid_argument:
            return {start_action::not_configured, start_reason::configuration};
        default:
            break;
        }
        break;
    case start_call::identity:
    case start_call::contents:
        if (code == errc::invalid_argument)
            return {start_action::not_configured, start_reason::configuration};
        [[fallthrough]];
    case start_call::journal:
    case start_call::engine:
        // A second reading of the same store gives the same verdict.
        switch (storage::recovery_failure_verdict(code).value_or(
          storage::recovery_store_verdict::unavailable)) {
        case storage::recovery_store_verdict::corrupt:
            return {start_action::damage, start_reason::store_content};
        case storage::recovery_store_verdict::lost:
            return {start_action::damage, start_reason::missing};
        case storage::recovery_store_verdict::unsupported:
            return {
              start_action::not_configured, start_reason::unsupported_format};
        case storage::recovery_store_verdict::ready:
        case storage::recovery_store_verdict::incomplete:
        case storage::recovery_store_verdict::unavailable:
            break;
        }
        break;
    }
    // A workload budget's own refusal, and a fixed bound's, is of the resource
    // kind; an allocation that failed and was turned into an error is not.
    if (
      code == errc::resource_exhausted
      && error.operation() == runtime::operation_kind::resource)
        return {start_action::not_configured, start_reason::budget};
    if (at == start_call::engine && code == errc::out_of_range)
        return {start_action::not_configured, start_reason::catalog};
    if (at == start_call::journal && code == errc::out_of_range)
        return {start_action::not_configured, start_reason::configuration};
    // A stop request's abort is told apart before this mapping runs; an
    // abort nothing asked for (a cancelled wait, an incomplete walk) is a
    // failed start, which the service manager restarts.
    return {start_action::failed, start_reason::start};
}

} // namespace kwaque::broker
