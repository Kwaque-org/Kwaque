#include "src/model/identity.h"
#include "src/model/identity_mint.h"
#include "src/model/metadata_group.h"
#include "src/model/topic_name.h"
#include "src/model/vnode.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <set>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

namespace {

namespace model = kwaque::model;
using model::hash_domain;

constexpr std::array<std::uint32_t, 6> rings{1, 2, 4, 16, 256, 4096};

struct vector_row final {
    hash_domain domain;
    std::string key;
    std::uint64_t hash;
    std::array<std::uint32_t, rings.size()> vnodes;
};
std::vector<vector_row> rows() {
    const auto* directory = std::getenv("TEST_SRCDIR");
    const auto* workspace = std::getenv("TEST_WORKSPACE");
    std::ifstream file{
      std::string{directory == nullptr ? "." : directory} + "/"
      + (workspace == nullptr ? "" : workspace)
      + "/src/model/tests/testdata/vnode_vectors.tsv"};
    std::vector<vector_row> found;
    for (std::string line; std::getline(file, line);) {
        if (line.empty() || line.front() == '#') continue;
        std::istringstream fields{line};
        unsigned domain = 0;
        std::string hex, hash;
        vector_row row{};
        fields >> domain >> hex >> hash;
        for (auto& vnode : row.vnodes)
            fields >> vnode;
        row.domain = static_cast<hash_domain>(domain);
        row.hash = std::stoull(hash, nullptr, 16);
        for (std::size_t at = 0; at != hex.size(); at += 2)
            row.key.push_back(
              static_cast<char>(std::stoul(hex.substr(at, 2), nullptr, 16)));
        found.push_back(std::move(row));
    }
    return found;
}

template<typename Id>
Id id_of(std::string_view octets) {
    std::array<std::uint8_t, Id::width> raw{};
    std::ranges::transform(octets, raw.begin(), [](char octet) {
        return static_cast<std::uint8_t>(octet);
    });
    return Id::make(raw).value();
}
std::uint64_t hash_of(const vector_row& row) {
    const std::string_view key{row.key};
    switch (row.domain) {
    case hash_domain::name: {
        const auto name = model::topic_name::make(
                            key.substr(model::tenant_id::width))
                            .value();
        return model::key_hash(
          model::name_key{
            id_of<model::tenant_id>(key.substr(0, model::tenant_id::width)),
            name});
    }
    case hash_domain::topic:
        return model::key_hash(id_of<model::topic_id>(key));
    case hash_domain::range:
        return model::key_hash(id_of<model::range_id>(key));
    case hash_domain::producer:
        return model::key_hash(id_of<model::producer_id>(key));
    case hash_domain::catalog:
    case hash_domain::group:
        break;
    }
    ADD_FAILURE() << "a vector of what is not hashed";
    return 0;
}

TEST(ModelVnodeTest, EachKeyIsWhereTheVectorsHaveIt) {
    const auto vectors = rows();
    ASSERT_EQ(vectors.size(), 88U);
    std::array<std::size_t, 7> seen{};
    for (const auto& row : vectors) {
        ++seen.at(static_cast<std::size_t>(row.domain));
        ASSERT_EQ(hash_of(row), row.hash);
        for (std::size_t i = 0; i != rings.size(); ++i)
            EXPECT_EQ(model::vnode_of(rings[i], row.hash), row.vnodes[i]);
    }
    EXPECT_EQ(seen, (std::array<std::size_t, 7>{0, 24, 24, 24, 16, 0, 0}));
    // The last of them are names, each with a topic and a range made beside it.
    for (std::size_t at = vectors.size() - 24; at != vectors.size(); at += 3)
        for (std::size_t beside = 1; beside != 3; ++beside)
            EXPECT_TRUE(
              model::always_together(
                vectors[at].hash, vectors[at + beside].hash));
}

TEST(ModelVnodeTest, ALargerRingSplitsAVnodeInTwo) {
    for (const auto& row : rows())
        for (std::uint32_t ring = 1; ring != model::ring_size_max; ring *= 2) {
            const auto vnode = model::vnode_of(ring, row.hash);
            EXPECT_LT(vnode, ring);
            EXPECT_EQ(model::vnode_of(2 * ring, row.hash) / 2, vnode);
        }
    EXPECT_EQ(model::vnode_of(1, ~std::uint64_t{0}), 0U);
    EXPECT_EQ(model::vnode_of(4096, ~std::uint64_t{0}), 4095U);
    EXPECT_FALSE(model::always_together(0, std::uint64_t{1} << 52U));
    EXPECT_TRUE(model::always_together(0, (std::uint64_t{1} << 52U) - 1));
}

// A seeded sequence, the same octets every run, and the last ones it gave.
class mixed_entropy final {
public:
    void fill(std::span<std::uint8_t, 16> out) noexcept {
        for (std::size_t word = 0; word < 2; ++word) {
            state_ += 0x9e3779b97f4a7c15ULL;
            auto mixed = state_;
            mixed = (mixed ^ (mixed >> 30U)) * 0xbf58476d1ce4e5b9ULL;
            mixed = (mixed ^ (mixed >> 27U)) * 0x94d049bb133111ebULL;
            mixed ^= mixed >> 31U;
            for (std::size_t octet = 0; octet < 8; ++octet)
                out[word * 8 + octet] = static_cast<std::uint8_t>(
                  mixed >> (octet * 8U));
        }
        std::ranges::copy(out, given.begin());
        ++fills;
    }
    std::array<std::uint8_t, 16> given{};
    std::size_t fills{0};

private:
    std::uint64_t state_{0x6b77617175650007ULL};
};

template<typename Id>
void mint_beside(mixed_entropy& entropy, std::uint64_t near, std::size_t many) {
    std::set<std::vector<std::uint8_t>> distinct;
    for (std::size_t i = 0; i != many; ++i) {
        const auto fills = entropy.fills;
        const auto id = model::mint_object_id_near<Id>(entropy, near).get();
        const std::vector<std::uint8_t> octets{
          id.bytes().begin(), id.bytes().end()};
        ASSERT_EQ(entropy.fills, fills + 1);
        ASSERT_EQ(octets[6] >> 4U, 4U);
        ASSERT_EQ(octets[8] >> 6U, 2U);
        for (std::uint32_t ring = 1; ring <= model::ring_size_max; ring *= 2)
            ASSERT_EQ(
              model::vnode_of(ring, model::key_hash(id)),
              model::vnode_of(ring, near));
        // Only the last octets are not as they were drawn.
        for (const std::size_t at : {0U, 5U, 7U, 9U, 11U})
            ASSERT_EQ(octets[at], entropy.given[at]);
        distinct.insert(octets);
    }
    EXPECT_EQ(distinct.size(), many);
}
// Some 4,096 hashes each, so 100,000 of them only where a build is asked for
// all it can check.
TEST(ModelVnodeTest, AnIdentityMintedNearAKeyIsAlwaysInItsVnode) {
    const std::size_t many = std::getenv("KWAQUE_FULL_SWEEPS") != nullptr
                               ? 16'667
                               : 300;
    mixed_entropy entropy;
    for (const auto* text : {"a", "orders.v1", "__kwaque"}) {
        const auto name = model::topic_name::make(text).value();
        const auto near = model::key_hash(
          model::name_key{id_of<model::tenant_id>("0123456789abcdef"), name});
        mint_beside<model::topic_id>(entropy, near, many);
        mint_beside<model::range_id>(entropy, near, many);
    }
}

// The counter carries from octet to octet, and leaves the others alone.
TEST(ModelVnodeTest, ASearchThatCarriesStaysInTheLastOctets) {
    class full_entropy final {
    public:
        void fill(std::span<std::uint8_t, 16> out) noexcept {
            std::ranges::fill(out, std::uint8_t{0xff});
        }
    } entropy;
    const auto plain = model::mint_object_id<model::topic_id>(entropy);
    for (std::uint64_t vnode = 0; vnode != 8; ++vnode) {
        const auto near = vnode << 52U;
        const auto id
          = model::mint_object_id_near<model::topic_id>(entropy, near).get();
        EXPECT_TRUE(model::always_together(model::key_hash(id), near));
        EXPECT_TRUE(
          std::ranges::equal(
            id.bytes().subspan(0, 12), plain.bytes().subspan(0, 12)));
    }
}

} // namespace
