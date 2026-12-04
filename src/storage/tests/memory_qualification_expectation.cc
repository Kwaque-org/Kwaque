#include "src/storage/sealed_expectation.h"
#include "src/storage/segment_leaf.h"
#include "src/storage/tests/memory_qualification_probe.h"
#include "src/storage/tests/sealed_expectation_fixture.h"

#include <cstdint>
#include <cstdio>
#include <vector>

namespace kwaque::storage::qualification {

// Encoding a sealed segment's expectation allocates nothing; decoding one
// allocates its publication's roots and their contexts, one allocation each.
// The in-memory expectation's size is reported beside the encoding's. A
// segment's content leaf folds a batch with no allocation.
void expectation_operation(std::string_view name) {
    if (name == "segment-leaf-fold") {
        const auto span = model::range_logical_span::make(
                            model::range_logical_end{100},
                            model::range_logical_end{101})
                            .value();
        const codec::semantic_batch_digest batch{
          testing::sealed_fixture::digest(0x11)};
        segment_content_leaf leaf;
        const auto folded = measure(name, 48, byte_count{}, [&] {
            for (int i = 0; i != 1000; ++i)
                leaf.fold(span, batch);
            return leaf;
        });
        require(folded != segment_content_leaf{}, "a leaf did not fold");
        return;
    }
    // What a seal publishes with its index named: two roots.
    const auto value = testing::sealed_fixture::sealed(true);
    std::printf(
      "sealed_expectation sizeof=%zu encoded_bytes=%zu\n",
      sizeof(sealed_segment_expectation),
      sealed_expectation_bytes(value.publication.roots.size()));
    const auto held = held_vector(value.publication.roots)
                        .checked_add(held_vector(value.roots))
                        .value();
    if (name == "sealed-expectation-encode") {
        const auto encoded = measure(name, 416, held, [&value] {
            return encode_sealed_expectation(value);
        });
        require(
          encoded && encoded->bytes().size() == 416,
          "a sealed expectation did not encode");
        return;
    }
    const auto encoded = encode_sealed_expectation(value).value();
    const auto input = encoded.bytes();
    const auto decoded = measure(name, input.size(), held, [&input] {
        return decode_sealed_expectation(input);
    });
    require(
      decoded && decoded->publication == value.publication
        && decoded->roots.size() == 2,
      "a sealed expectation did not decode as it was encoded");
}
} // namespace kwaque::storage::qualification
