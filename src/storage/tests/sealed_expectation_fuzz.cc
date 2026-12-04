#include "src/storage/sealed_expectation.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <span>

// Any bytes decode or are refused as data, never otherwise: malformed,
// unsupported, or a root refused as its own reader refuses it, past what an
// object holds; whatever decodes encodes again to exactly those bytes, since
// nothing the encoding stores is lost and nothing it derives is stored.
extern "C" int
LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    namespace storage = kwaque::storage;
    // Past the largest encoding plus one root: the size checks are reached.
    if (size > storage::sealed_expectation_maximum_bytes + 64) return 0;
    const std::span<const char> input{
      reinterpret_cast<const char*>(data), size};
    const auto decoded = storage::decode_sealed_expectation(input);
    if (!decoded) {
        const auto code = decoded.error().code();
        if (
          code != kwaque::errc::malformed_data
          && code != kwaque::errc::unsupported_format
          && code != kwaque::errc::resource_exhausted)
            std::abort();
        return 0;
    }
    const auto encoded = storage::encode_sealed_expectation(*decoded);
    if (!encoded || !std::ranges::equal(encoded->bytes(), input)) std::abort();
    return 0;
}
