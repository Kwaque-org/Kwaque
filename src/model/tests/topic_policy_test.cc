#include "src/base/units.h"
#include "src/codec/envelope.h"
#include "src/codec/limits.h"
#include "src/model/batch_codec.h"
#include "src/model/served_time.h"
#include "src/model/topic_policy.h"
#include "src/runtime/time.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace {

using namespace kwaque;
using model::bounds_of;
using model::policy_field;
using model::policy_field_set;
using model::policy_limits;
using model::standard_topic_policy;
using model::topic_policy;
using model::topic_policy_values;
using runtime::monotonic_duration;
using enum model::policy_field;

constexpr std::uint64_t none = std::numeric_limits<std::uint64_t>::max();
constexpr std::uint64_t second = 1'000'000'000;
constexpr std::uint64_t day = 86'400 * second;

constexpr std::array every{
  retry_depth,
  maximum_record_bytes,
  maximum_batch_bytes,
  segment_bytes,
  segment_lifetime,
  retention_time,
  retention_bytes,
  retry_window};

static_assert(sizeof(topic_policy) == 64);
static_assert(std::is_trivially_copyable_v<topic_policy>);
static_assert(!std::is_default_constructible_v<topic_policy>);
static_assert(!std::is_constructible_v<topic_policy, topic_policy_values>);

// The table's numbers are the codec's of its first profile.
static_assert(
  bounds_of(maximum_record_bytes).most
  == codec::limits_config{}.max_record_bytes.value());
static_assert(
  model::policy_batch_overhead_bytes
  == codec::envelope_prefix_bytes + model::submitted_batch_fixed_bytes.value());
static_assert(
  bounds_of(maximum_batch_bytes).most
  == codec::limits_config{}.max_expanded_batch_bytes.value()
       + model::policy_batch_overhead_bytes);
static_assert(
  model::policy_batch_assignment_bytes
  == model::assigned_batch_fixed_bytes.value()
       - model::submitted_batch_fixed_bytes.value());

topic_policy_values
with(topic_policy_values values, policy_field field, std::uint64_t number) {
    values.assign(field, number);
    return values;
}

// A request that names these.
topic_policy_values
naming(std::initializer_list<std::pair<policy_field, std::uint64_t>> fields) {
    topic_policy_values request;
    for (const auto& [field, number] : fields)
        request.name(field, number);
    return request;
}

topic_policy standard() {
    return topic_policy::make(standard_topic_policy).value();
}

// What an empty segment takes: its smallest size less what closes it.
byte_count room(byte_count segment) {
    return byte_count{segment.value() - segment.value() / 20 - 40'000};
}

using resolved = std::expected<topic_policy, policy_field>;
resolved field_of(std::expected<topic_policy, model::policy_refusal> made) {
    if (made) return *made;
    return std::unexpected(made.error().field);
}

resolved created(
  const topic_policy_values& request,
  const topic_policy& defaults = standard(),
  std::uint64_t largest = bounds_of(maximum_batch_bytes).most) {
    return field_of(
      model::resolve_policy(
        nullptr,
        request,
        {},
        defaults,
        {.maximum_batch_bytes = byte_count{largest},
         .empty_segment_takes = room}));
}

resolved altered(
  const topic_policy& base,
  const topic_policy_values& request,
  policy_field_set reset = {},
  std::uint64_t largest = bounds_of(maximum_batch_bytes).most) {
    return field_of(
      model::resolve_policy(
        &base,
        request,
        reset,
        standard(),
        {.maximum_batch_bytes = byte_count{largest},
         .empty_segment_takes = room}));
}

std::uint64_t in(const topic_policy& policy, policy_field field) {
    return policy.values().number(field);
}

TEST(TopicPolicyTest, TheStandardPolicyIsOne) {
    const auto made = topic_policy::make(standard_topic_policy);
    ASSERT_TRUE(made.has_value());
    EXPECT_EQ(made->values(), standard_topic_policy);
    EXPECT_EQ(in(*made, retry_depth), 8U);
    EXPECT_EQ(in(*made, maximum_record_bytes), 1'048'576U);
    EXPECT_EQ(in(*made, maximum_batch_bytes), 1'052'672U);
    EXPECT_EQ(in(*made, segment_bytes), 1'000'000'000U);
    EXPECT_EQ(in(*made, segment_lifetime), 3'600 * second);
    EXPECT_EQ(in(*made, retention_time), 7 * day);
    EXPECT_EQ(in(*made, retention_bytes), none);
    EXPECT_EQ(in(*made, retry_window), day);
}

TEST(TopicPolicyTest, EachBoundIsTakenAndOnePastItIsRefused) {
    struct row final {
        policy_field field;
        std::uint64_t least, most;
        bool unlimited;
    };
    for (const auto& [field, least, most, unlimited] : std::array{
           row{retry_depth, 1, 32, false},
           row{maximum_record_bytes, 1, 1'048'576, false},
           row{maximum_batch_bytes, 201, 8'388'808, false},
           row{segment_bytes, 1'048'576, 2'000'000'000, false},
           row{segment_lifetime, 60 * second, 365 * day, false},
           row{retention_time, 60 * second, 36'500 * day, true},
           row{retention_bytes, 1'048'576, 62'259 * 2'000'000'000ULL, true},
           row{retry_window, 60 * second, 365 * day, false},
         }) {
        SCOPED_TRACE(static_cast<int>(field));
        EXPECT_EQ(bounds_of(field).least, least);
        EXPECT_EQ(bounds_of(field).most, most);
        // The other fields at whichever end leaves this one its own bounds.
        const auto beside = [&](std::uint64_t number) {
            auto values = standard_topic_policy;
            const bool low = number <= least;
            if (field == maximum_batch_bytes && low)
                values = with(values, maximum_record_bytes, 1);
            if (field == segment_lifetime || field == retry_window)
                values = with(values, retention_time, none);
            if (field == retention_time && low) {
                values = with(values, segment_lifetime, 60 * second);
                values = with(values, retry_window, 60 * second);
            }
            if (field == retention_bytes)
                values = with(
                  values, segment_bytes, low ? 1'048'576 : 2'000'000'000);
            return with(values, field, number);
        };
        for (const auto number : {least, most})
            EXPECT_TRUE(topic_policy::make(beside(number)).has_value())
              << number;
        for (const auto number : {least - 1, most + 1}) {
            const auto refused = topic_policy::make(beside(number));
            ASSERT_FALSE(refused.has_value()) << number;
            EXPECT_EQ(refused.error(), field) << number;
        }
        if (field != retry_depth) {
            const auto made = topic_policy::make(beside(none));
            EXPECT_EQ(made.has_value(), unlimited);
            if (!made) EXPECT_EQ(made.error(), field);
        }
    }
}

TEST(TopicPolicyTest, EachRuleBesideAnotherFieldNamesTheOneThatBreaksIt) {
    struct row final {
        policy_field other;
        std::uint64_t beside;
        policy_field field;
        std::uint64_t most;
    };
    for (const auto& [other, beside, field, most] : std::array{
           row{maximum_batch_bytes, 4'096, maximum_record_bytes, 3'896},
           row{retention_bytes, 5'000'000, segment_bytes, 5'000'000},
           row{retention_time, 2 * day, segment_lifetime, 2 * day},
           row{
             segment_bytes, 2'000'000, retention_bytes, 62'259 * 2'000'000ULL},
           row{retention_time, 2 * day, retry_window, 2 * day},
         }) {
        SCOPED_TRACE(static_cast<int>(field));
        auto values = standard_topic_policy;
        if (field == maximum_record_bytes || other == maximum_batch_bytes)
            values = with(values, maximum_record_bytes, 1);
        values = with(values, other, beside);
        EXPECT_TRUE(topic_policy::make(with(values, field, most)).has_value());
        const auto refused = topic_policy::make(with(values, field, most + 1));
        ASSERT_FALSE(refused.has_value());
        EXPECT_EQ(refused.error(), field);
    }
}

TEST(TopicPolicyTest, ASetHoldsTheEightFieldsBitsAndNoOther) {
    std::uint32_t bit = 1;
    policy_field_set all;
    for (const auto field : every) {
        EXPECT_EQ(policy_field_set{field}.bits(), bit);
        EXPECT_EQ(policy_field_set{field}.first(), field);
        EXPECT_FALSE(all.contains(field));
        all.add(field);
        EXPECT_TRUE(all.contains(field));
        bit <<= 1U;
    }
    EXPECT_EQ(all.bits(), 0xffU);
    EXPECT_EQ(policy_field_set::of_bits(0xff), all);
    for (std::uint32_t past = 8; past != 32; ++past)
        EXPECT_FALSE(policy_field_set::of_bits(std::uint32_t{1} << past));
    all.remove(retry_depth);
    EXPECT_EQ(all.first(), maximum_record_bytes);
    EXPECT_EQ(
      (all & policy_field_set{retry_depth, retry_window}).bits(), 0x80U);
}

// One named field is enough for a small topic: the others follow it down.
TEST(TopicPolicyTest, UnnamedFieldsFollowANamedOneDown) {
    const auto brief = created(naming({{retention_time, 60 * second}}));
    ASSERT_TRUE(brief.has_value());
    EXPECT_EQ(brief->values().set, policy_field_set{retention_time});
    EXPECT_EQ(in(*brief, segment_lifetime), 60 * second);
    EXPECT_EQ(in(*brief, retry_window), 60 * second);
    EXPECT_EQ(in(*brief, segment_bytes), 1'000'000'000U);

    const auto small = created(naming({{segment_bytes, 1'048'576}}));
    ASSERT_TRUE(small.has_value());
    const auto taken = room(byte_count{1'048'576}).value();
    EXPECT_EQ(in(*small, maximum_batch_bytes), taken - 16);
    EXPECT_EQ(in(*small, maximum_record_bytes), taken - 16 - 200);
    EXPECT_EQ(small->values().set, policy_field_set{segment_bytes});

    const auto kept = created(naming({{retention_bytes, 4'000'000}}));
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(in(*kept, segment_bytes), 4'000'000U);

    const auto single = created(naming({{maximum_batch_bytes, 201}}));
    ASSERT_TRUE(single.has_value());
    EXPECT_EQ(in(*single, maximum_record_bytes), 1U);

    // Nothing named, below a broker's own limit.
    const auto limited = created({}, standard(), 4'096);
    ASSERT_TRUE(limited.has_value());
    EXPECT_EQ(in(*limited, maximum_batch_bytes), 4'096U);
    EXPECT_EQ(in(*limited, maximum_record_bytes), 3'896U);
    EXPECT_TRUE(limited->values().set.empty());
}

TEST(TopicPolicyTest, ANamedFieldIsTakenAsItIsOrRefused) {
    struct row final {
        topic_policy_values request;
        policy_field refused;
    };
    const auto defaults = topic_policy::make(
                            with(standard_topic_policy, retention_bytes, 1e9))
                            .value();
    for (const auto& [request, refused] : std::vector<row>{
           {naming({{retry_depth, 33}}), retry_depth},
           {naming({{maximum_batch_bytes, 200}}), maximum_batch_bytes},
           {naming({{maximum_batch_bytes, 8'388'809}}), maximum_batch_bytes},
           {naming({{segment_lifetime, 8 * day}}), segment_lifetime},
           {naming({{retry_window, 8 * day}}), retry_window},
           {naming({{retention_time, day}, {segment_lifetime, 2 * day}}),
            segment_lifetime},
           {naming({{segment_bytes, 2'000'000}, {retention_bytes, 1'999'999}}),
            segment_bytes},
           {naming({{segment_bytes, 1'048'576}, {maximum_batch_bytes, 1e6}}),
            maximum_batch_bytes},
           {naming(
              {{maximum_batch_bytes, 4'096}, {maximum_record_bytes, 3'897}}),
            maximum_record_bytes},
           {naming({{retention_bytes, 62'260 * 1'000'000'000ULL}}),
            retention_bytes},
           // The unnamed retention would have to rise.
           {naming({{segment_bytes, 1'000'000'001}}), segment_bytes},
         }) {
        const auto made = created(request, defaults);
        ASSERT_FALSE(made.has_value()) << static_cast<int>(refused);
        EXPECT_EQ(made.error(), refused);
    }
}

// A segment that has no room for a batch of any size is refused by the field
// that made it so.
TEST(TopicPolicyTest, ASegmentThatTakesNoBatchIsRefused) {
    const auto resolve =
      [](const topic_policy_values& request, std::uint64_t taken) {
          const auto takes = [taken](byte_count) { return byte_count{taken}; };
          return field_of(
            model::resolve_policy(
              nullptr,
              request,
              {},
              standard(),
              {.maximum_batch_bytes = byte_count{1'052'672},
               .empty_segment_takes = takes}));
      };
    EXPECT_TRUE(resolve(naming({{segment_bytes, 1'048'576}}), 217));
    for (const std::uint64_t taken : {0U, 15U, 16U, 216U}) {
        EXPECT_EQ(
          resolve(naming({{segment_bytes, 1'048'576}}), taken),
          std::unexpected(segment_bytes));
        EXPECT_EQ(
          resolve(naming({{retention_bytes, 1'048'576}}), taken),
          std::unexpected(retention_bytes));
        EXPECT_EQ(resolve({}, taken), std::unexpected(maximum_batch_bytes));
    }
}

TEST(TopicPolicyTest, AnAlterationChangesWhatItNamesAndKeepsTheRest) {
    const auto base = created(naming(
                                {{retention_time, 3 * day},
                                 {segment_lifetime, 1'800 * second}}))
                        .value();
    const auto same = altered(base, {});
    EXPECT_EQ(same, base);

    const auto longer = altered(base, naming({{retention_time, 30 * day}}));
    ASSERT_TRUE(longer.has_value());
    EXPECT_EQ(in(*longer, segment_lifetime), 1'800 * second);
    EXPECT_EQ(in(*longer, retention_time), 30 * day);
    EXPECT_EQ(longer->values().set, base.values().set);

    // An unnamed window follows the time down, and a named lifetime refuses.
    const auto brief = altered(
      base, naming({{retention_time, 3'600 * second}}));
    ASSERT_TRUE(brief.has_value());
    EXPECT_EQ(in(*brief, retry_window), 3'600 * second);
    EXPECT_EQ(
      altered(base, naming({{retention_time, 60 * second}})),
      std::unexpected(segment_lifetime));

    const auto reset = altered(base, {}, {segment_lifetime});
    ASSERT_TRUE(reset.has_value());
    EXPECT_EQ(in(*reset, segment_lifetime), 3'600 * second);
    EXPECT_EQ(reset->values().set, policy_field_set{retention_time});
    EXPECT_EQ(
      altered(base, naming({{retention_time, day}}), {retention_time}),
      std::unexpected(retention_time));
}

// What an unnamed field was lowered to is not kept against its user: it rises
// again with the field that held it, to the default and no further.
TEST(TopicPolicyTest, AFieldThatWasHeldDownRisesAgain) {
    const auto brief = created(naming({{retention_time, 60 * second}})).value();
    const auto longer = altered(brief, naming({{retention_time, 7 * day}}));
    ASSERT_TRUE(longer.has_value());
    EXPECT_EQ(in(*longer, segment_lifetime), 3'600 * second);
    EXPECT_EQ(in(*longer, retry_window), day);
    const auto some = altered(
      brief, naming({{retention_time, 1'800 * second}}));
    ASSERT_TRUE(some.has_value());
    EXPECT_EQ(in(*some, segment_lifetime), 1'800 * second);

    // Each way that one field holds another, to the end of the chain.
    const auto little = created(naming({{retention_bytes, 1'048'576}})).value();
    EXPECT_EQ(in(little, segment_bytes), 1'048'576U);
    EXPECT_LT(in(little, maximum_record_bytes), 1'000'000U);
    const auto much = altered(
      little, naming({{retention_bytes, 1'000'000'000'000}}));
    ASSERT_TRUE(much.has_value());
    EXPECT_EQ(much->values().set, policy_field_set{retention_bytes});
    EXPECT_EQ(in(*much, segment_bytes), 1'000'000'000U);
    EXPECT_EQ(in(*much, maximum_batch_bytes), 1'052'672U);
    EXPECT_EQ(in(*much, maximum_record_bytes), 1'048'576U);
    const auto reset = altered(little, {}, {retention_bytes});
    ASSERT_TRUE(reset.has_value());
    EXPECT_EQ(reset->values(), standard_topic_policy);

    // One that nothing held stays, whatever the default is today, and so does
    // one that somebody named.
    const auto kept = topic_policy::make(
                        with(standard_topic_policy, segment_lifetime, day / 2))
                        .value();
    const auto beside = altered(kept, naming({{retention_time, 30 * day}}));
    ASSERT_TRUE(beside.has_value());
    EXPECT_EQ(in(*beside, segment_lifetime), day / 2);
    const auto named
      = created(naming({{retention_time, day}, {segment_lifetime, day}}))
          .value();
    const auto still = altered(named, naming({{retention_time, 7 * day}}));
    ASSERT_TRUE(still.has_value());
    EXPECT_EQ(in(*still, segment_lifetime), day);
}

// A policy that a smaller segment's room would refuse today stands too.
TEST(TopicPolicyTest, ASegmentThatIsNotChangedIsNotAskedItsRoomAgain) {
    const auto base = standard();
    const auto less_room = [](byte_count) { return byte_count{1'000'000}; };
    const auto altered_to = [&](policy_field field, std::uint64_t number) {
        return field_of(
          model::resolve_policy(
            &base,
            naming({{field, number}}),
            {},
            standard(),
            {.maximum_batch_bytes = byte_count{8'388'808},
             .empty_segment_takes = less_room}));
    };
    const auto kept = altered_to(retention_time, 30 * day);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(in(*kept, maximum_batch_bytes), 1'052'672U);
    const auto resized = altered_to(segment_bytes, 500'000'000);
    ASSERT_TRUE(resized.has_value());
    EXPECT_EQ(in(*resized, maximum_batch_bytes), 999'984U);
}

// What a refusal says beside the field: the most that was left of it, and what
// the others had come to.
TEST(TopicPolicyTest, ARefusalSaysWhatWasLeft) {
    const policy_limits limits{
      .maximum_batch_bytes = byte_count{4'096}, .empty_segment_takes = room};
    const auto refused = model::resolve_policy(
      nullptr,
      naming({{maximum_record_bytes, 1'048'576}}),
      {},
      standard(),
      limits);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error().field, maximum_record_bytes);
    EXPECT_EQ(refused.error().most, 3'896U);
    EXPECT_EQ(refused.error().beside.maximum_batch_bytes, byte_count{4'096});
    const auto alone = model::resolve_policy(
      nullptr, naming({{segment_lifetime, 366 * day}}), {}, standard(), limits);
    ASSERT_FALSE(alone.has_value());
    EXPECT_EQ(alone.error().most, 365 * day);
}

// A broker's limits are asked of what an alteration changes: a policy that they
// would refuse today stands, and its other fields can be altered.
TEST(TopicPolicyTest, ALimitIsNotAskedOfAPolicyThatStands) {
    const auto base
      = created(naming({{maximum_batch_bytes, 4'194'304}})).value();
    constexpr std::uint64_t lowered = 1'052'672;
    const auto kept = altered(
      base, naming({{retention_time, day}}), {}, lowered);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(in(*kept, maximum_batch_bytes), 4'194'304U);
    const auto resized = altered(
      base, naming({{segment_bytes, 32'000'000}}), {}, lowered);
    ASSERT_TRUE(resized.has_value());
    EXPECT_EQ(in(*resized, maximum_batch_bytes), 4'194'304U);
    EXPECT_EQ(
      altered(base, naming({{maximum_batch_bytes, 2'097'152}}), {}, lowered),
      std::unexpected(maximum_batch_bytes));
    // Named again as it is, as one who sends every field does.
    EXPECT_EQ(
      altered(base, naming({{maximum_batch_bytes, 4'194'304}}), {}, lowered),
      base);
    EXPECT_EQ(
      altered(base, naming({{segment_bytes, 2'000'000}}), {}, lowered),
      std::unexpected(maximum_batch_bytes));
    // By way of the retained bytes too, which take an unnamed segment down.
    EXPECT_EQ(
      altered(base, naming({{retention_bytes, 2'000'000}}), {}, lowered),
      std::unexpected(maximum_batch_bytes));
}

// The rules, written again.
bool holds(const topic_policy_values& of, std::uint64_t largest) {
    const auto at = [&](policy_field field) { return of.number(field); };
    const auto between =
      [&](policy_field field, std::uint64_t least, std::uint64_t most) {
          return at(field) >= least && at(field) <= most;
      };
    return between(retry_depth, 1, 32)
           && between(maximum_record_bytes, 1, 1'048'576)
           && between(maximum_batch_bytes, 201, largest)
           && between(segment_bytes, 1'048'576, 2'000'000'000)
           && between(segment_lifetime, 60 * second, 365 * day)
           && (between(retention_time, 60 * second, 36'500 * day) || at(retention_time) == none)
           && between(retry_window, 60 * second, 365 * day)
           && at(maximum_record_bytes) + 200 <= at(maximum_batch_bytes)
           && at(maximum_batch_bytes) + 16 <= room(of.segment_bytes).value()
           && at(segment_lifetime) <= at(retention_time)
           && at(retry_window) <= at(retention_time)
           && at(segment_bytes) <= at(retention_bytes)
           && (at(retention_bytes) == none || at(retention_bytes) / 62'259 < at(segment_bytes) || (at(retention_bytes) / 62'259 == at(segment_bytes) && at(retention_bytes) % 62'259 == 0));
}

struct draws final {
    std::uint64_t state;
    std::uint64_t next() {
        state ^= state << 13U;
        state ^= state >> 7U;
        state ^= state << 17U;
        return state;
    }
    std::uint64_t below(std::uint64_t most) { return next() % most; }
};

// A number of a field, most often one that another field's bounds.
std::uint64_t drawn(draws& from, policy_field field) {
    const auto [least, most] = bounds_of(field);
    const auto kind = from.below(16);
    if (kind == 0) return least - 1;
    if (kind == 1) return most + 1;
    if (kind == 2) return least;
    if (kind == 3) return most;
    if (kind < 6 && (field == retention_time || field == retention_bytes))
        return none;
    if (field == retry_depth) return 1 + from.below(32);
    // Even over the magnitudes, so that small and large meet.
    const auto widths = static_cast<std::uint64_t>(
      std::bit_width(most - least));
    const auto span = std::uint64_t{1} << (1 + from.below(widths));
    return std::min(most, least + from.below(span));
}

// The most that the others leave a field, written again; `none` where no rule
// does.
std::uint64_t left(const topic_policy_values& of, policy_field field) {
    switch (field) {
    case maximum_record_bytes:
        return of.maximum_batch_bytes.value() - 200;
    case maximum_batch_bytes:
        return room(of.segment_bytes).value() - 16;
    case segment_bytes:
        return of.retention_bytes.value();
    case segment_lifetime:
    case retry_window:
        return of.retention_time.nanoseconds();
    case retention_bytes:
        return 62'259 * of.segment_bytes.value();
    case retry_depth:
    case retention_time:
        return none;
    }
    return none;
}

// Whatever a request names: a policy that holds every rule, keeps each named
// field and gives every other the most it may have, up to where it stood or, if
// it stood as low as it was held, to its default; or a refusal of a field that
// was named, of a request that no other value of the rest makes a policy.
TEST(TopicPolicyTest, RefusalsNameANamedFieldAndOthersGiveWay) {
    draws from{0x9e3779b97f4a7c15};
    std::array<std::size_t, model::policy_field_count> refusals{};
    std::size_t made = 0;
    std::size_t risen = 0;
    std::optional<topic_policy> base;
    std::optional<topic_policy> offered;
    for (int round = 0; round != 200'000; ++round) {
        const bool alter = base && from.below(2) == 0;
        // An operator's defaults are a policy like any other, fields that the
        // file names included.
        const auto defaults = offered && from.below(3) == 0 ? *offered
                                                            : standard();
        auto stood = alter ? base->values() : defaults.values();
        if (!alter) stood.set = {};
        // What each field is at the most, and those that somebody named.
        auto wanted = stood;
        topic_policy_values request;
        policy_field_set reset;
        for (const auto field : every) {
            const auto choice = from.below(alter ? 4 : 3);
            if (choice == 0) {
                const auto number = drawn(from, field);
                request.name(field, number);
                wanted.name(field, number);
            } else if (choice == 3) {
                reset.add(field);
                wanted.set.remove(field);
                wanted.assign(field, defaults.values().number(field));
            } else if (
              alter && !stood.set.contains(field)
              && stood.number(field) == left(stood, field)) {
                wanted.assign(
                  field,
                  std::max(
                    stood.number(field), defaults.values().number(field)));
            }
        }
        const std::uint64_t largest = from.below(2) == 0 ? 8'388'808U
                                                         : 1'052'672U;
        const auto policy = model::resolve_policy(
          alter ? &*base : nullptr,
          request,
          reset,
          defaults,
          {.maximum_batch_bytes = byte_count{largest},
           .empty_segment_takes = room});
        // A batch that stands is not held to the limit.
        const auto limit = [&](const topic_policy_values& of) {
            return alter && of.maximum_batch_bytes == stood.maximum_batch_bytes
                     ? std::uint64_t{8'388'808}
                     : largest;
        };
        if (!policy) {
            const auto field = policy.error().field;
            ASSERT_TRUE(wanted.set.contains(field)) << "round " << round;
            ++refusals[static_cast<std::size_t>(field)];
            // The others at the least they may be: were the request to make a
            // policy at all, it would with these.
            auto least = wanted;
            for (const auto other : every) {
                if (wanted.set.contains(other) || other == retry_depth)
                    continue;
                auto to = bounds_of(other).least;
                // Neither retained bytes nor a segment may fall below what the
                // other needs of it.
                if (other == retention_bytes)
                    to = std::max(to, wanted.segment_bytes.value());
                if (other == segment_bytes) to = wanted.retention_bytes.value();
                least.assign(other, std::min(wanted.number(other), to));
            }
            ASSERT_FALSE(holds(least, limit(least))) << "round " << round;
            continue;
        }
        ++made;
        const auto& got = policy->values();
        ASSERT_TRUE(holds(got, limit(got))) << "round " << round;
        ASSERT_EQ(got.set, wanted.set) << "round " << round;
        for (const auto field : every) {
            const auto number = got.number(field);
            if (wanted.set.contains(field)) {
                ASSERT_EQ(number, wanted.number(field)) << "round " << round;
                continue;
            }
            ASSERT_LE(number, wanted.number(field)) << "round " << round;
            risen += alter && number > stood.number(field) ? 1 : 0;
            if (number == wanted.number(field)) continue;
            // One more would break a rule.
            const auto more = with(got, field, number + 1);
            ASSERT_FALSE(holds(more, limit(more)))
              << "round " << round << " field " << static_cast<int>(field);
        }
        if (from.below(4) == 0) base = *policy;
        if (from.below(16) == 0) offered = *policy;
    }
    EXPECT_GT(made, 20'000U);
    EXPECT_GT(risen, 1'000U);
    for (const auto field : every)
        EXPECT_GT(refusals[static_cast<std::size_t>(field)], 100U)
          << static_cast<int>(field);
}

// The sums that an expiry and a retry make of a policy's times, from the first
// moment served to a century later, are times still.
TEST(TopicPolicyTest, ThePolicysTimesFitTheTimeServed) {
    const model::served_time last{36'500 * day};
    for (const auto field : {segment_lifetime, retention_time, retry_window})
        for (const auto span : {bounds_of(field).least, bounds_of(field).most})
            for (const auto from : {model::served_time{1}, last}) {
                const auto once = from.checked_add(monotonic_duration{span});
                ASSERT_TRUE(once.has_value());
                EXPECT_TRUE(once->checked_add(
                  monotonic_duration{bounds_of(retry_window).most}));
            }
    EXPECT_FALSE(model::served_time{1}.checked_add(model::unlimited_time));
}

} // namespace
