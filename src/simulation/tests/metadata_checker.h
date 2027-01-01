#pragma once

#include "src/metadata/alteration.h"
#include "src/metadata/apply.h"
#include "src/metadata/commands.h"
#include "src/metadata/objects_held.h"
#include "src/metadata/objects_topic.h"
#include "src/metadata/proposer.h"
#include "src/metadata/service.h"
#include "src/metadata/tests/state_model.h"
#include "src/model/identity.h"
#include "src/model/outcome.h"
#include "src/model/topic_policy.h"
#include "src/model/topic_state.h"

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace kwaque::simulation::testing {

// Reads of what is there now.
struct read_topic final {
    model::topic_id topic;
};
struct read_name final {
    model::tenant_id tenant;
    std::string name;
};
// What a client, or the broker for one, asked of one vnode. A creation has
// identities that the model knows its topic by until the broker's are seen.
struct asked_of_vnode final {
    model::command_id request;
    std::variant<
      metadata::create_topic,
      metadata::seal_topic,
      metadata::delete_topic,
      metadata::topic_sealed,
      metadata::purge_topic,
      metadata::seal_range,
      metadata::delete_range,
      metadata::update_range_policy,
      metadata::topic_alteration,
      metadata::open_segment,
      metadata::begin_roll,
      metadata::fail_roll,
      metadata::seal_segment,
      metadata::expire_segments,
      metadata::segments_deleted,
      metadata::trim_range,
      metadata::declare_lost,
      metadata::init_producer,
      metadata::expire_producers,
      read_topic,
      read_name>
      what;
};

// Judges the answers of one vnode by the model alone, whatever the order was in
// which the commands under way met: it keeps every state that all the answers
// so far leave possible. A command took effect at one moment between its asking
// and its answer; one that was never answered may take effect as long as the
// broker lives, or not at all.
class vnode_checker final {
public:
    using handle = std::uint64_t;

    vnode_checker(std::uint32_t number, std::uint32_t ring);

    // Every one is asked before it is answered.
    [[nodiscard]] handle ask(asked_of_vnode);
    // False where no order of what was asked gives that answer.
    [[nodiscard]] bool answered(handle, const metadata::command_outcome&);
    [[nodiscard]] bool answered(handle, const metadata::topic_found&);
    // What the broker calls the range of a topic that it has named, for whoever
    // is to ask something of it.
    void range_is(const model::topic_id&, const model::range_id&);
    // Nothing is under way any more: what was asked has happened or never will.
    void life_ended();
    // Whether the state is one of those that may be, as which it is known from
    // here on. Nothing is under way.
    [[nodiscard]] bool is_seen(const metadata::group_objects&);

    [[nodiscard]] const metadata::testing::state_model& state() const {
        return possible_.front().model;
    }
    [[nodiscard]] std::size_t possible() const noexcept {
        return possible_.size();
    }
    // Why the last of them was false.
    [[nodiscard]] const std::string& why() const noexcept { return why_; }

private:
    struct read final {
        bool there{false};
        model::topic_id topic;
        model::topic_state state{};
        std::uint64_t epoch{0};
        std::uint64_t version{0};
        model::tenant_id tenant{};
        std::string name{};
        model::command_id creator{};
        std::optional<model::topic_policy> policy{};
        std::vector<metadata::testing::state_model::kept_answer> answers{};
        bool operator==(const read&) const = default;
    };
    using effect = std::variant<metadata::command_verdict, read>;
    struct possibility final {
        metadata::testing::state_model model;
        // Of those under way, the ones that took effect.
        std::map<handle, effect> done;
        bool operator==(const possibility&) const = default;
    };

    // How much time went by is not known here, but that an expiry says: it is
    // taken for one of what is all old enough, or of what is not.
    static effect
    take(metadata::testing::state_model&, const asked_of_vnode&, bool old);
    static metadata::command_answer
    alter(metadata::testing::state_model&, const metadata::topic_alteration&);
    void close_over();
    static void put(std::vector<possibility>&, possibility);
    // Leaves those for which `which` holds, which may name a topic on the way.
    // An answer that is none: whether what was asked may still happen.
    [[nodiscard]] bool ended(handle, model::proposer_outcome);
    template<typename Which>
    bool leave(const char* why, Which&& which);
    [[nodiscard]] bool is_own(const model::topic_id&) const;
    bool name_topic(
      possibility&,
      model::topic_id expected,
      const model::topic_id& seen) const;

    std::vector<possibility> possible_;
    std::map<handle, asked_of_vnode> under_way_;
    std::vector<model::topic_id> own_;
    handle next_{0};
    std::string why_;
};

} // namespace kwaque::simulation::testing
