#pragma once

#include "src/base/invariant.h"
#include "src/base/units.h"

#include <algorithm>
#include <cstdint>
#include <expected>
#include <utility>

namespace kwaque::metadata {

// What is planned for in memory, in bytes.
struct planned_load final {
    // On the shard whose group it is.
    std::uint64_t own{0};
    // On all the broker's shards together, each of which has about the same
    // part of it.
    std::uint64_t shared{0};

    planned_load& operator+=(const planned_load& more) noexcept {
        own += more.own;
        shared += more.shared;
        return *this;
    }
    planned_load& operator-=(const planned_load& less) noexcept {
        own -= less.own;
        shared -= less.shared;
        return *this;
    }
    bool operator==(const planned_load&) const = default;
};

// What the state of a shard's groups holds in memory, and what the commands on
// their way may still add to it, against what the shard has for it. Both are
// sums of the most that an object is charged, so memory that was promised is
// there when a command is applied, which nothing can refuse any more. So as
// long as each object stays within what it was planned for, all may grow at
// once.
//
// Only what makes the state grow is ever refused: what ends something or
// frees it goes on past the bound, since it alone makes room, if only once a
// walk that keeps what it freed has passed. What a walk keeps is held as it is
// kept, and was promised to nobody: there are never more commands on their way
// than the journal takes at once, and one walk at a time.
//
// Producers are the one kind that clients make without end, and those in use
// never go. So they have a bound of their own within it, an eighth of the
// whole, that ranges are not planned for. They stop growing sooner than the
// rest, too: a range may come to hold more than was planned, and those of the
// last minute, which nothing may remove yet, would keep a roll from its room.
class state_account final {
public:
    // Told as the state comes near its bound, and once it left it again.
    using telling = void (*)(void* context, bool near) noexcept;
    struct shortage final {
        // The command's, and what is left to all that grow.
        byte_count needed, left;
    };
    // What a command may add, from before it is proposed until it is applied or
    // it is known that it never will be. The account outlives it.
    class promise final {
    public:
        promise() noexcept = default;
        promise(promise&& other) noexcept
          : of_(std::exchange(other.of_, nullptr))
          , bytes_(other.bytes_)
          , producers_(other.producers_) {}
        promise& operator=(promise&& other) noexcept {
            if (this != &other) {
                give_back();
                of_ = std::exchange(other.of_, nullptr);
                bytes_ = other.bytes_;
                producers_ = other.producers_;
            }
            return *this;
        }
        promise(const promise&) = delete;
        promise& operator=(const promise&) = delete;
        ~promise() { give_back(); }

    private:
        friend class state_account;
        promise(
          state_account& of,
          std::uint64_t bytes,
          std::uint32_t producers) noexcept
          : of_(&of)
          , bytes_(bytes)
          , producers_(producers) {}
        void give_back() noexcept {
            if (auto* of = std::exchange(of_, nullptr)) {
                of->promised_ -= bytes_;
                of->producers_promised_ -= producers_;
            }
        }
        state_account* of_{nullptr};
        std::uint64_t bytes_{0};
        std::uint32_t producers_{0};
    };

    // `producer` is what each of them is charged; with none they have no bound
    // of their own.
    explicit state_account(
      byte_count bound, byte_count producer = byte_count{}) noexcept
      : bound_(bound.value())
      , producer_(producer.value()) {}
    state_account(const state_account&) = delete;
    state_account& operator=(const state_account&) = delete;
    state_account(state_account&&) = delete;
    state_account& operator=(state_account&&) = delete;
    ~state_account() {
        KWAQUE_INVARIANT(
          invariant_id{"KQ-METADATA-STATE-PROMISED"},
          promised_ == 0,
          "a shard's state went before a command that it promised memory to");
    }

    // For a command that makes the state grow by `most` at the most.
    [[nodiscard]] std::expected<promise, shortage>
    grow(byte_count most) noexcept {
        return grow_to(most_grown().value(), most, 0);
    }
    // For one that makes a producer.
    [[nodiscard]] std::expected<promise, shortage>
    grow_producer(byte_count most) noexcept {
        if (producers_ + producers_promised_ >= producers_max())
            return std::unexpected(shortage{most, byte_count{}});
        // Half way from where room is made of them to where all growth ends.
        return grow_to(bound_ / 32 * 29, most, 1);
    }
    // For one that ends or frees something.
    [[nodiscard]] promise go_on(byte_count most) noexcept {
        promised_ += most.value();
        return promise{*this, most.value(), 0};
    }

    // Some of the state held `before` and holds `now`.
    void settle(std::uint64_t before, std::uint64_t now) noexcept {
        held_ += now;
        held_ -= before;
        // A sixteenth lies between the two marks, so that a state that comes
        // and goes at one is not told each time.
        const auto part = bound_ / 16;
        const bool near = held_ > (near_ ? 13 : 14) * part;
        if (near != std::exchange(near_, near) && tell_) tell_(context_, near);
    }
    // Some of the state had so many producers and has now so many.
    void settle_producers(std::uint64_t before, std::uint64_t now) noexcept {
        producers_ += now;
        producers_ -= before;
    }
    // From now on.
    void tell(telling with, void* context) noexcept {
        tell_ = with;
        context_ = context;
    }

    [[nodiscard]] bool near() const noexcept { return near_; }
    [[nodiscard]] byte_count bound() const noexcept {
        return byte_count{bound_};
    }
    // What it may grow to. The last sixteenth is for what goes on past that,
    // which needs memory too until it gives some back.
    [[nodiscard]] byte_count most_grown() const noexcept {
        return byte_count{bound_ - bound_ / 16};
    }
    // What of that ranges may be planned for: the rest is the producers'.
    [[nodiscard]] byte_count most_planned() const noexcept {
        return byte_count{
          most_grown().value() - (producer_ == 0 ? 0 : bound_ / 8)};
    }
    [[nodiscard]] std::uint64_t producers() const noexcept {
        return producers_;
    }
    [[nodiscard]] std::uint64_t producers_max() const noexcept {
        return producer_ == 0 ? ~std::uint64_t{0} : bound_ / 8 / producer_;
    }
    // How many of them have to go before new ones have room again, or the rest
    // of the state has.
    [[nodiscard]] std::uint64_t producers_over() const noexcept {
        if (producer_ == 0) return 0;
        const auto mark = producers_max() - producers_max() / 4;
        return producers_ > mark ? producers_ - mark : 0;
    }
    [[nodiscard]] std::uint64_t producers_before_others() const noexcept {
        if (producer_ == 0) return 0;
        const auto full = bound_ / 16 * 14;
        const auto above = held_ > full ? held_ - full : 0;
        return std::min(producers_, (above + producer_ - 1) / producer_);
    }
    [[nodiscard]] byte_count held() const noexcept { return byte_count{held_}; }
    [[nodiscard]] byte_count promised() const noexcept {
        return byte_count{promised_};
    }

private:
    [[nodiscard]] std::expected<promise, shortage> grow_to(
      std::uint64_t mark, byte_count most, std::uint32_t producers) noexcept {
        const auto taken = held_ + promised_;
        const auto left = mark > taken ? mark - taken : 0;
        if (most.value() > left)
            return std::unexpected(shortage{most, byte_count{left}});
        promised_ += most.value();
        producers_promised_ += producers;
        return promise{*this, most.value(), producers};
    }

    std::uint64_t bound_, producer_, held_{0}, promised_{0};
    std::uint64_t producers_{0}, producers_promised_{0};
    bool near_{false};
    telling tell_{nullptr};
    void* context_{nullptr};
};

} // namespace kwaque::metadata
