#pragma once

#include "src/codec/digest.h"
#include "src/codec/error.h"
#include "src/codec/integer.h"

#include <seastar/core/byteorder.hh>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace kwaque::codec {

// Little-endian fields one after another in a caller's array, whose size the
// caller has checked.
class wire_writer final {
public:
    explicit wire_writer(std::span<char> out) noexcept
      : out_(out) {}
    template<fixed_width_integer T>
    wire_writer& number(T value) noexcept {
        seastar::write_le<T>(take(sizeof(T)), value);
        return *this;
    }
    template<typename Id>
    wire_writer& id(const Id& value) noexcept {
        std::copy(value.bytes().begin(), value.bytes().end(), take(Id::width));
        return *this;
    }
    template<typename Digest>
    wire_writer& digest(const Digest& value) noexcept {
        const auto raw = value.bytes();
        std::copy(raw.begin(), raw.end(), take(raw.size()));
        return zeros(digest_slot_bytes - raw.size());
    }
    wire_writer& zeros(std::size_t count) noexcept {
        std::fill_n(take(count), count, '\0');
        return *this;
    }
    wire_writer& text(std::string_view value) noexcept {
        std::copy(value.begin(), value.end(), take(value.size()));
        return *this;
    }
    [[nodiscard]] std::size_t size() const noexcept { return at_; }

private:
    char* take(std::size_t count) noexcept {
        auto* here = out_.subspan(at_, count).data();
        at_ += count;
        return here;
    }
    std::span<char> out_;
    std::size_t at_{0};
};

// The same fields read back. The first field that is not what it must be is
// kept with its place; what is read after it is of no use.
class wire_reader final {
public:
    wire_reader(
      std::span<const char> in,
      field_context context,
      std::uint16_t field) noexcept
      : in_(in)
      , context_(context)
      , field_(field) {}

    template<fixed_width_integer T>
    [[nodiscard]] T number() noexcept {
        return seastar::read_le<T>(take(sizeof(T)));
    }
    // A value of an enumeration from 1 to `last`: 0 is malformed, one above is
    // of a newer format.
    [[nodiscard]] std::uint16_t code(std::uint16_t last) noexcept {
        const auto value = number<std::uint16_t>();
        require(value != 0, 2);
        require(value <= last, 2, errc::unsupported_format);
        return value;
    }
    template<typename Id>
    [[nodiscard]] Id id() noexcept {
        const auto value = maybe<Id>();
        require(value.has_value(), Id::width);
        return value.value_or(Id{});
    }
    // Nothing for the nil ID.
    template<typename Id>
    [[nodiscard]] std::optional<Id> maybe() noexcept {
        std::array<std::uint8_t, Id::width> raw{};
        const auto* from = take(Id::width);
        std::transform(from, from + Id::width, raw.begin(), [](char byte) {
            return static_cast<std::uint8_t>(byte);
        });
        const auto value = Id::make(raw);
        return value ? std::optional{*value} : std::nullopt;
    }
    template<typename Digest>
    [[nodiscard]] Digest digest() noexcept {
        content_digest raw{};
        const auto* from = take(raw.size());
        std::transform(from, from + raw.size(), raw.begin(), [](char byte) {
            return static_cast<unsigned char>(byte);
        });
        zeros(digest_slot_bytes - raw.size());
        return Digest{raw};
    }
    void zeros(std::size_t count) noexcept {
        const auto* from = take(count);
        require(
          std::all_of(from, from + count, [](char byte) { return byte == 0; }),
          count);
    }
    [[nodiscard]] std::string_view text(std::size_t count) noexcept {
        return {take(count), count};
    }
    // Refuses the field of `width` bytes just read.
    void require(
      bool holds,
      std::size_t width,
      errc reason = errc::malformed_data) noexcept {
        if (holds || failed_) return;
        failed_ = error{
          reason, context_.family, field_, context_.origin + at_ - width};
    }
    [[nodiscard]] result<void> outcome() const noexcept {
        if (failed_) return failure(*failed_);
        return {};
    }
    [[nodiscard]] std::size_t size() const noexcept { return at_; }

private:
    const char* take(std::size_t count) noexcept {
        const auto* here = in_.subspan(at_, count).data();
        at_ += count;
        return here;
    }
    std::span<const char> in_;
    field_context context_;
    std::uint16_t field_;
    std::size_t at_{0};
    std::optional<error> failed_;
};

} // namespace kwaque::codec
