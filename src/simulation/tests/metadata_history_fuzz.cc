#include "src/runtime/testing/fuzz_verdict.h"
#include "src/runtime/testing/seastar_fuzz.h"
#include "src/simulation/tests/metadata_history_run.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

extern "C" int
LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    using namespace kwaque;
    if (size > simulation::testing::metadata_history_max_input) return 0;
    std::vector<std::uint8_t> owned;
    if (size != 0) owned.assign(data, data + size);
    runtime::testing::run_fuzz_input([owned = std::move(owned)] {
        const auto report = simulation::testing::run_metadata_history(owned);
        if (!report.holds())
            runtime::testing::fail_fuzz_verdict(
              report.word,
              report.about + " (life " + std::to_string(report.lives) + ")");
    });
    return 0;
}
