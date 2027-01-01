#include "src/metadata/tests/metadata_objects_fuzz_cases.h"
#include "src/runtime/testing/seastar_fuzz.h"

#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

extern "C" int
LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > kwaque::metadata::testing::metadata_objects_fuzz_max_input)
        return 0;
    std::vector<std::uint8_t> owned;
    if (size != 0) owned.assign(data, data + size);
    kwaque::runtime::testing::run_fuzz_input([owned = std::move(owned)] {
        kwaque::metadata::testing::exercise_objects_case(owned);
    });
    return 0;
}
