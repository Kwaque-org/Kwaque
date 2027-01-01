#include "src/metadata/tests/state_history.h"
#include "src/runtime/testing/fuzz_verdict.h"
#include "src/runtime/testing/seastar_fuzz.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

extern "C" int
LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    using namespace kwaque;
    if (size > metadata::testing::state_history_max_input) return 0;
    std::vector<std::uint8_t> owned;
    if (size != 0) owned.assign(data, data + size);
    runtime::testing::run_fuzz_input([owned = std::move(owned)] {
        const auto report = metadata::testing::run_state_history(owned);
        if (!report.broke.empty())
            runtime::testing::fail_fuzz_verdict(
              "state",
              report.broke + " (step " + std::to_string(report.step) + ")");
    });
    return 0;
}
