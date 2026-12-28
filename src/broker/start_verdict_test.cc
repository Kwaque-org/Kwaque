#include "src/base/error.h"
#include "src/broker/start_verdict.h"
#include "src/runtime/error.h"
#include "src/runtime/file_error.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <optional>
#include <ostream>
#include <vector>

namespace kwaque::broker {
void PrintTo(const start_verdict& verdict, std::ostream* out) {
    *out << "{" << static_cast<int>(verdict.action) << ", "
         << to_string(verdict.reason) << "}";
}

namespace {
using runtime::file_failure_detail;
using runtime::operation_error;
using runtime::operation_kind;

constexpr std::array every_call{
  start_call::root,
  start_call::mount_marker,
  start_call::lock,
  start_call::probe,
  start_call::identity,
  start_call::contents,
  start_call::journal,
  start_call::engine};
constexpr start_verdict permission{
  start_action::not_configured, start_reason::permission};
constexpr start_verdict device{start_action::end_device, start_reason::device};
constexpr start_verdict descriptors{
  start_action::end_device, start_reason::descriptors};
constexpr start_verdict space{
  start_action::not_configured, start_reason::space};
constexpr start_verdict configuration{
  start_action::not_configured, start_reason::configuration};
constexpr start_verdict content{
  start_action::damage, start_reason::store_content};
constexpr start_verdict missing{start_action::damage, start_reason::missing};
constexpr start_verdict unsupported{
  start_action::not_configured, start_reason::unsupported_format};
constexpr start_verdict budget{
  start_action::not_configured, start_reason::budget};
constexpr start_verdict catalog{
  start_action::not_configured, start_reason::catalog};
constexpr start_verdict failed{start_action::failed, start_reason::start};
constexpr start_verdict defect{start_action::end_defect, start_reason::start};

// What a file's failure says for itself is the same wherever it is met, and
// whatever code came with it.
TEST(StartVerdictTest, AFileFailureMeansTheSameAtEveryCall) {
    struct row final {
        file_failure_detail detail;
        start_verdict verdict;
    };
    for (const auto& [detail, verdict] : std::array{
           row{file_failure_detail::permission, permission},
           row{file_failure_detail::device_io, device},
           row{file_failure_detail::device_gone, device},
           row{file_failure_detail::read_only, device},
           row{file_failure_detail::descriptor_limit, descriptors},
           row{file_failure_detail::no_space, space},
           row{file_failure_detail::quota, space},
         })
        for (const auto at : every_call)
            for (const auto code :
                 {runtime::file_failure_code(detail),
                  errc::not_found,
                  errc::corrupt_data,
                  errc::wrong_context})
                EXPECT_EQ(
                  start_error_action(
                    runtime::make_file_error(code, detail), at),
                  verdict)
                  << to_string(at);
}

// Every other code, at the calls before the store is read, at those that read
// it, and at the journals and the engines: one row a code, and a code without
// one fails.
TEST(StartVerdictTest, EachCodeHasOneMeaningAtEachCall) {
    struct row final {
        errc code;
        start_verdict naming, reading, engine;
        // Where a journal's meaning is not an engine's.
        std::optional<start_verdict> journal{};
    };
    const std::vector<row> rows{
      {errc::permission_denied, permission, permission, permission},
      {errc::io_failure, device, device, device},
      {errc::corrupt_data, failed, content, content},
      {errc::malformed_data, failed, content, content},
      {errc::truncated_data, failed, content, content},
      // A directory where store.meta belongs, or a file where a directory
      // does, at the store; at the root, what the configuration names.
      {errc::wrong_context, configuration, content, content},
      {errc::is_a_directory, configuration, content, content},
      {errc::not_a_directory, configuration, content, content},
      {errc::not_found, configuration, missing, missing},
      // Whole bytes another build reads: refused, and never marked.
      {errc::unsupported_format, failed, unsupported, unsupported},
      {errc::invalid_argument, configuration, configuration, failed},
      // A catalog too long; fewer journal files than are in use.
      {errc::out_of_range, failed, failed, catalog, configuration},
      {errc::invariant_violation, defect, defect, defect},
      {errc::resource_exhausted, failed, failed, failed},
      {errc::timed_out, failed, failed, failed},
      {errc::unavailable, failed, failed, failed},
      {errc::fault_injected, failed, failed, failed},
      {errc::aborted, failed, failed, failed},
      {errc::closed, failed, failed, failed},
      {errc::queue_full, failed, failed, failed},
      {errc::already_exists, failed, failed, failed},
      {errc::directory_not_empty, failed, failed, failed},
      {errc::wrong_shard, failed, failed, failed},
      {errc::network_failure, failed, failed, failed},
      {errc::dns_failure, failed, failed, failed},
      {errc::replay_divergence, failed, failed, failed},
    };
    for (int value = 1; value <= static_cast<int>(errc_last); ++value)
        EXPECT_EQ(
          std::ranges::count(rows, static_cast<errc>(value), &row::code), 1)
          << make_error_code(static_cast<errc>(value)).message();
    for (const auto& [code, naming, reading, engine, journal] : rows) {
        const operation_error error{code, operation_kind::file};
        for (const auto at : every_call)
            EXPECT_EQ(
              start_error_action(error, at),
              at == start_call::engine    ? engine
              : at == start_call::journal ? journal.value_or(engine)
              : at == start_call::identity || at == start_call::contents
                ? reading
                : naming)
              << make_error_code(code).message() << " at " << to_string(at);
    }
}

// The start's own budget, and a fixed bound, refuse with the resource kind; an
// allocation that failed does not, and is restarted.
TEST(StartVerdictTest, ABudgetsRefusalIsTheConfigurations) {
    const operation_error refused{
      errc::resource_exhausted, operation_kind::resource};
    const operation_error allocation{
      errc::resource_exhausted, operation_kind::file};
    for (const auto at : every_call) {
        EXPECT_EQ(start_error_action(refused, at), budget) << to_string(at);
        EXPECT_EQ(start_error_action(allocation, at), failed) << to_string(at);
    }
}

} // namespace
} // namespace kwaque::broker
