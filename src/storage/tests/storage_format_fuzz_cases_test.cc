#include "src/storage/tests/storage_format_fixture.h"
#include "src/storage/tests/storage_format_fuzz_cases.h"
#include "src/storage/tests/storage_metadata_fixture.h"

#include <gtest/gtest.h>

namespace kwaque::storage::testing {
TEST(StorageFuzzCasesTest, FamiliesMutationsAndCompatibleNestedProfiles) {
    for (std::uint8_t kind = 0; kind < 7; ++kind) {
        for (std::uint8_t mutation = 0; mutation < 9; ++mutation) {
            for (const auto variant :
                 std::array<std::uint8_t, 4>{0, 1, 2, 255}) {
                const std::array<std::uint8_t, 8> script{
                  kind, mutation, 0, mutation, 31, 0, 7, variant};
                exercise_storage_case(script);
                seastar::thread::maybe_yield();
            }
        }
    }
}
// A PREPARE before the last of its write carries no padding, and every mutation
// is refused as for the last.
TEST(StorageFuzzCasesTest, AWriteMemberBeforeItsLastIsUnpadded) {
    for (std::uint8_t mutation = 0; mutation < 9; ++mutation)
        for (const auto variant : std::array<std::uint8_t, 4>{0, 1, 2, 255}) {
            const std::array<std::uint8_t, 8> script{
              2, mutation, 64, mutation, 31, 0, 7, variant};
            exercise_storage_case(script);
            seastar::thread::maybe_yield();
        }
}
// A byte of a block's or a WAL PREPARE's child body flipped under the
// container's rewritten checksums is corrupt, whatever the headers' lengths.
TEST(StorageFuzzCasesTest, AChildBodyFlippedUnderRepairedSumsIsCorrupt) {
    for (const auto kind : std::array<std::uint8_t, 2>{1, 2})
        for (const auto variant : std::array<std::uint8_t, 3>{0, 20, 40}) {
            const std::size_t outer = (variant & 8U) != 0   ? 4096U
                                      : (variant & 4U) != 0 ? 40U
                                                            : 32U;
            const std::size_t inner = (variant & 32U) != 0   ? 4096U
                                      : (variant & 16U) != 0 ? 40U
                                                             : 32U;
            const auto at = outer + (kind == 2 ? 168U : 144U) + inner + 100U;
            for (std::uint8_t bit = 0; bit != 8; ++bit) {
                const std::array<std::uint8_t, 8> script{
                  kind,
                  0,
                  0,
                  3,
                  static_cast<std::uint8_t>(at & 255U),
                  static_cast<std::uint8_t>(at >> 8U),
                  bit,
                  variant};
                exercise_storage_case(script);
            }
            seastar::thread::maybe_yield();
        }
}
TEST(StorageFuzzCasesTest, ResourceFailuresCancellationMarksAndTerminalOrigin) {
    for (std::uint8_t kind = 0; kind < 6; ++kind) {
        for (const auto flags :
             std::array<std::uint8_t, 6>{2, 4, 8, 16, 32, 62}) {
            const std::array<std::uint8_t, 8> script{
              kind, 0, flags, 0, 0, 0, 0, 0};
            exercise_storage_case(script);
        }
    }
}
TEST(StorageFuzzCasesTest, RawGoldenObjectsAndMalformedMaximumInput) {
    for (std::uint8_t kind = 0; kind < 6; ++kind) {
        const storage_fixture fixture{static_cast<storage_case>(kind)};
        std::vector<std::uint8_t> script{kind, 0, 1, 0, 0, 0, 0, 0};
        script.insert(script.end(), fixture.wire.begin(), fixture.wire.end());
        exercise_storage_case(script);
        script.resize(storage_fuzz_max_input, 0xff);
        exercise_storage_case(script);
    }
    exercise_storage_case({});
    const std::vector<std::uint8_t> oversized(storage_fuzz_max_input + 1, 255);
    exercise_storage_case(oversized);
}
TEST(StorageFuzzCasesTest, MetadataObjectsRepairChecksumsAndIndependentPins) {
    for (std::uint8_t kind = 7; kind <= 10; ++kind) {
        for (std::uint8_t mutation = 0; mutation < 20; ++mutation) {
            for (const auto variant :
                 std::array<std::uint8_t, 5>{0, 2, 4, 24, 216}) {
                const std::array<std::uint8_t, 8> script{
                  kind, mutation, 64, mutation, 31, 0, 0, variant};
                exercise_storage_case(script);
                seastar::thread::maybe_yield();
            }
        }
    }
}
// A root whose anchor was changed inside the covered extent, with its checksums
// and digest repaired, is another valid root; one changed to an anchor outside
// the extent is refused.
TEST(StorageFuzzCasesTest, AnIndexRootIsRebuiltWithTheAnchorsItCarries) {
    exercise_storage_case(
      std::array<std::uint8_t, 14>{7, 2, 64, 3, 0, 7, 0, 7, 2, 64, 3, 0, 7, 0});
    exercise_storage_case(std::array<std::uint8_t, 8>{7, 2, 64, 3, 0, 3, 0, 7});
    for (const auto variant : std::array<std::uint8_t, 3>{0, 4, 8}) {
        const std::size_t header = (variant & 8U) != 0   ? 4096U
                                   : (variant & 4U) != 0 ? 40U
                                                         : 32U;
        // The fixed part of a root, then the first page's reference, whose
        // last eight bytes are its anchor.
        const auto anchor = header + 168U + 48U;
        for (std::size_t byte = 0; byte < 8; ++byte)
            for (std::uint8_t bit = 0; bit < 8; ++bit) {
                const auto at = anchor + byte;
                exercise_storage_case(
                  std::array<std::uint8_t, 8>{
                    7,
                    2,
                    64,
                    3,
                    static_cast<std::uint8_t>(at & 0xffU),
                    static_cast<std::uint8_t>(at >> 8U),
                    bit,
                    variant});
                seastar::thread::maybe_yield();
            }
    }
}
TEST(
  StorageFuzzCasesTest, MetadataWalksRequireEveryOrderedPageBeforeCompletion) {
    for (std::uint8_t kind = 11; kind <= 12; ++kind)
        for (std::uint8_t mutation = 0; mutation < 12; ++mutation)
            for (const auto variant : std::array<std::uint8_t, 3>{0, 2, 88}) {
                exercise_storage_case(
                  std::array<std::uint8_t, 8>{
                    kind, 0, 0, mutation, 0, 0, 0, variant});
                seastar::thread::maybe_yield();
            }
}
TEST(StorageFuzzCasesTest, MalformedPaddingRejectsAcrossFragmentLayouts) {
    for (const bool is_manifest : {false, true}) {
        const metadata_fixture fixture{is_manifest};
        const auto page = fixture.page_wire(0);
        const std::array original_refs{fixture.reference(page, 0)};
        for (const bool is_root : {false, true}) {
            const auto original = is_root ? fixture.root_wire(original_refs)
                                          : page;
            const std::size_t fixed = is_manifest ? (is_root ? 88U : 92U)
                                                  : (is_root ? 168U : 172U);
            // An index root follows each reference with a first anchor.
            const std::size_t tail = is_root ? (is_manifest ? 48U : 56U)
                                             : fixture.entries
                                                 * (is_manifest ? 120U : 16U);
            const auto padding_begin = 32U + fixed + tail;
            ASSERT_LT(padding_begin, original.size());
            for (const auto bad :
                 {padding_begin,
                  (padding_begin + original.size()) / 2U,
                  original.size() - 1U}) {
                auto refs = original_refs;
                auto wire = original;
                wire[bad] ^= 1;
                repair(wire);
                if (!is_root) refs[0] = fixture.reference(wire, 0);
                const auto pin = codec::immutable_object_digest{
                  index::digest_of(is_root ? wire : fixture.root_wire(refs))};
                for (const std::size_t width : {1U, 7U, 67U, 4096U}) {
                    const auto seen = observe_metadata(
                      fixture, is_root, wire, refs, pin, width);
                    ASSERT_TRUE(seen.error.has_value());
                    EXPECT_EQ(seen.error->code(), errc::malformed_data);
                    EXPECT_EQ(seen.error->family(), is_manifest ? 9U : 8U);
                    EXPECT_EQ(seen.consumed.value(), 0U);
                    // A padding check points into its failing chunk, between
                    // the padding start and the corrupted byte (origin 71, a
                    // one-byte prefix).
                    EXPECT_GE(seen.error->byte_offset(), 72U + padding_begin);
                    EXPECT_LE(seen.error->byte_offset(), 72U + bad);
                }
            }
        }
    }
    // Includes the saved eight-byte reproducer: 07 01 40 0b 1f 00 00 00.
    // Layout varies independently of mutation, unlike the broad case matrix.
    for (std::uint8_t kind = 7; kind <= 10; ++kind)
        for (std::uint8_t width = 0; width < 4; ++width)
            exercise_storage_case(
              std::array<std::uint8_t, 8>{kind, width, 64, 11, 31, 0, 0, 0});
}

TEST(StorageFuzzCasesTest, MetadataRawInputsRestrictionsAndBoundaryModes) {
    for (std::uint8_t kind = 7; kind <= 10; ++kind) {
        const metadata_fixture fixture{kind >= 9};
        const auto page = fixture.page_wire(0);
        const std::array refs{fixture.reference(page, 0)};
        const auto wire = kind % 2U != 0 ? fixture.root_wire(refs) : page;
        std::vector<std::uint8_t> raw{kind, 0, 1, 0, 0, 0, 0, 0};
        raw.insert(raw.end(), wire.begin(), wire.end());
        exercise_storage_case(raw);
        raw.resize(storage_fuzz_max_input, 255);
        exercise_storage_case(raw);
        for (const auto flags :
             std::array<std::uint8_t, 8>{2, 4, 8, 16, 32, 62, 64, 128})
            exercise_storage_case(
              std::array<std::uint8_t, 8>{kind, 0, flags, 0, 0, 0, 0, 0});
    }
}
TEST(StorageFuzzCasesTest, MetadataIndependentFixedBytesAndExactHashes) {
    struct golden {
        bool manifest;
        std::size_t header;
        const char* page_prefix;
        const char* root_prefix;
        const char* page_digest;
        const char* root_digest;
    };
    const std::array cases{
      golden{
        false,
        32,
        "4b5142460800010001002000e001000000000000000000001733694086360e8c",
        "4b5142460800010001002000e00100000000000000000000181d500f39ef72a2",
        "9a80b14ad14fb36c79d8e1eb3a0d87f3",
        "616956846c718b3ffec79c82690d553f"},
      golden{
        false,
        4096,
        "4b5142460800020001000010000200000000000000000000c504de3d2e65c58f",
        "4b51424608000200010000100002000000000000000000000679a106b73f0d96",
        "54b6ad14b069fcb1241158c65bd62e0e",
        "243e962d4c522343c31e05c6a5d9d66d"},
      golden{
        true,
        32,
        "4b5142460900010001002000e001000000000000000000007c355425cc601459",
        "4b5142460900010001002000e00100000000000000000000f86e91cf2d6f1be4",
        "89287057bf15d585c0e7db3e25c908b6",
        "d75c790f9c85e70c31cc62280300b639"},
      golden{
        true,
        4096,
        "4b514246090002000100001000020000000000000000000054cfb2d0a118ec63",
        "4b5142460900020001000010000200000000000000000000dd399e532f05bfec",
        "d25ac7fed856b145c06b0efb35bb0e5c",
        "f8e7ddc2d3bf8afd2fe76ae872968741"}};
    for (const auto& known : cases) {
        const metadata_fixture fixture{known.manifest, 2, 1, known.header};
        const auto page = fixture.page_wire(0);
        const std::array refs{fixture.reference(page, 0)};
        const auto root = fixture.root_wire(refs);
        EXPECT_EQ(page.substr(0, 32), hex(known.page_prefix));
        EXPECT_EQ(root.substr(0, 32), hex(known.root_prefix));
        EXPECT_TRUE(
          std::ranges::equal(
            std::bit_cast<std::array<char, 16>>(index::digest_of(page)),
            hex(known.page_digest)));
        EXPECT_TRUE(
          std::ranges::equal(
            std::bit_cast<std::array<char, 16>>(index::digest_of(root)),
            hex(known.root_digest)));
        for (const bool is_root : {false, true}) {
            const auto& wire = is_root ? root : page;
            const auto seen = observe_metadata(
              fixture,
              is_root,
              wire,
              refs,
              codec::immutable_object_digest{index::digest_of(root)},
              7);
            EXPECT_FALSE(seen.error.has_value());
            EXPECT_EQ(seen.consumed.value(), wire.size());
            EXPECT_TRUE(
              std::ranges::equal(
                std::bit_cast<std::array<char, 16>>(seen.digest),
                hex(is_root ? known.root_digest : known.page_digest)));
        }
    }
}
TEST(
  StorageFuzzCasesTest, MetadataBodyComparisonPreservesOpaqueOptionalHeaders) {
    for (const bool is_manifest : {false, true}) {
        const metadata_fixture fixture{is_manifest};
        const auto page
          = is_manifest
              ? manifest::expected_page(
                  fixture.page_header(0), fixture.manifest_entries(0), 512, 41)
              : index::page_wire(
                  fixture.index_entries(0), fixture.index_context, 0, 0, 41);
        for (const bool is_root : {false, true}) {
            std::array refs{fixture.reference(page, 0)};
            auto wire = is_root ? (is_manifest
                                     ? manifest::expected_root(
                                         fixture.manifest_header, refs, 512, 41)
                                     : index::root_wire(
                                         refs, fixture.index_context, 41))
                                : page;
            const auto canonical = index::digest_of(wire);
            // A one-byte optional extension is legal and changes nothing
            // decoded.
            wire[40] = 'x';
            repair(wire);
            if (!is_root) refs[0] = fixture.reference(wire, 0);
            const auto pin = codec::immutable_object_digest{
              index::digest_of(is_root ? wire : fixture.root_wire(refs))};
            const auto seen = observe_metadata(
              fixture, is_root, wire, refs, pin, 7);
            ASSERT_FALSE(seen.error.has_value());
            EXPECT_EQ(seen.consumed.value(), wire.size());
            EXPECT_EQ(seen.digest, canonical);
        }
    }
}

TEST(StorageFuzzCasesTest, MetadataCompatibilityVersionsRequireReadableBodies) {
    struct version {
        std::uint16_t writer, reader;
        errc expected;
    };
    const std::array versions{
      version{0, 0, errc::unsupported_format},
      version{0, 1, errc::malformed_data},
      version{1, 0, errc::unsupported_format},
      version{1, 1, errc::success},
      version{1, 2, errc::malformed_data},
      version{2, 1, errc::success},
      version{2, 2, errc::unsupported_format},
      version{65535, 1, errc::success}};
    for (const bool is_manifest : {false, true}) {
        for (const bool is_root : {false, true}) {
            const metadata_fixture fixture{is_manifest};
            const auto page = fixture.page_wire(0);
            for (const auto& version : versions) {
                std::array refs{fixture.reference(page, 0)};
                auto candidate = is_root ? fixture.root_wire(refs) : page;
                put(candidate, 6, version.writer, 2);
                put(candidate, 8, version.reader, 2);
                repair(candidate);
                if (!is_root) refs[0] = fixture.reference(candidate, 0);
                const auto digest = codec::immutable_object_digest{
                  index::digest_of(
                    is_root ? candidate : fixture.root_wire(refs))};
                const auto seen = observe_metadata(
                  fixture, is_root, candidate, refs, digest, 7);
                EXPECT_EQ(
                  seen.error ? seen.error->code() : errc::success,
                  version.expected);
                EXPECT_EQ(
                  seen.consumed.value(),
                  version.expected == errc::success ? candidate.size() : 0U);
            }
        }
    }
}
TEST(
  StorageFuzzCasesTest, RepinnedMetadataDoesNotAuthenticateMissingExtentData) {
    for (std::uint8_t mutation = 0; mutation < 8; ++mutation)
        exercise_storage_case(
          std::array<std::uint8_t, 8>{13, 0, 0, mutation, 0, 0, 0, 0});
}
} // namespace kwaque::storage::testing
