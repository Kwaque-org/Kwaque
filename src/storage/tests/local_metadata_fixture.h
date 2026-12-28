#pragma once

#include "src/codec/tests/format_fixture.h"

#include <string>
#include <string_view>

namespace kwaque::storage::testing::local_fixture {
inline std::string read(std::string_view name) {
    return codec::testing::format_fixture::read_file(
      "src/storage/tests/testdata/local_metadata/" + std::string{name} + ".hex",
      65536);
}

} // namespace kwaque::storage::testing::local_fixture
