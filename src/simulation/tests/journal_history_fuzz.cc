#include "src/raft/tests/journal_history.h"
#include "src/runtime/testing/fuzz_verdict.h"
#include "src/runtime/testing/seastar_fuzz.h"
#include "src/simulation/tests/journal_history_run.h"

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

extern "C" int
LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    using namespace kwaque;
    if (size > simulation::testing::journal_history_fuzz_max_input) return 0;
    std::vector<std::uint8_t> owned;
    if (size != 0) owned.assign(data, data + size);
    runtime::testing::run_fuzz_input([owned = std::move(owned)] {
        const auto report = simulation::testing::run_journal_history(
          raft::testing::decode_journal_history(owned));
        if (!report.holds())
            runtime::testing::fail_fuzz_verdict(
              report.word,
              report.about + " (life " + std::to_string(report.lives) + ")");
    });
    return 0;
}
