#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <system_error>

namespace kwaque {

// Text built in place in a buffer of fixed capacity, for writers that may not
// allocate: a fatal diagnostic, a report written just before the process
// ends. What does not fit is dropped.
template<std::size_t Capacity>
class fixed_text final {
public:
    static constexpr std::size_t capacity = Capacity;

    void append(std::string_view value) noexcept {
        const auto copied = std::min(value.size(), remaining());
        std::copy_n(value.data(), copied, storage_.data() + size_);
        size_ += copied;
    }

    void append(char value) noexcept { append(std::string_view{&value, 1}); }

    void append_number(std::uint64_t value) noexcept {
        std::array<char, 20> digits{};
        const auto [end, error] = std::to_chars(
          digits.data(), digits.data() + digits.size(), value);
        if (error == std::errc{}) {
            append(
              std::string_view{
                digits.data(), static_cast<std::size_t>(end - digits.data())});
        }
    }

    // `width` lowercase hexadecimal digits, the low ones of `value`.
    void append_hex(std::uint64_t value, std::size_t width) noexcept {
        std::array<char, 16> digits{};
        width = std::min(width, digits.size());
        for (auto index = width; index != 0; --index) {
            digits[index - 1] = hex_digits[value & 0xfU];
            value >>= 4U;
        }
        append(std::string_view{digits.data(), width});
    }

    void append_hex(std::span<const std::uint8_t> bytes) noexcept {
        for (const auto byte : bytes) {
            append(hex_digits[byte >> 4U]);
            append(hex_digits[byte & 0xfU]);
        }
    }

    // At most `input_limit` bytes of `value`, with every byte that is not
    // printable ASCII escaped, so the text stays one line.
    void
    append_escaped(std::string_view value, std::size_t input_limit) noexcept {
        for (const char raw : value.substr(0, input_limit)) {
            const auto character = static_cast<unsigned char>(raw);
            switch (character) {
            case '\\':
                append("\\\\");
                break;
            case '\n':
                append("\\n");
                break;
            case '\r':
                append("\\r");
                break;
            case '\t':
                append("\\t");
                break;
            default:
                if (character < 0x20 || character > 0x7e) {
                    append("\\x");
                    append(hex_digits[character >> 4U]);
                    append(hex_digits[character & 0xfU]);
                } else {
                    append(raw);
                }
                break;
            }
        }
        if (value.size() > input_limit) {
            append("<truncated>");
        }
    }

    // At most `input_limit` bytes of `value` on one line: control bytes are
    // escaped, everything else, a backslash included, is kept, so text that
    // was escaped already reads the same.
    void append_on_one_line(
      std::string_view value, std::size_t input_limit) noexcept {
        for (const char raw : value.substr(0, input_limit)) {
            const auto character = static_cast<unsigned char>(raw);
            if (character == '\n') {
                append("\\n");
            } else if (character < 0x20 || character == 0x7f) {
                append("\\x");
                append(hex_digits[character >> 4U]);
                append(hex_digits[character & 0xfU]);
            } else {
                append(raw);
            }
        }
        if (value.size() > input_limit) {
            append("<truncated>");
        }
    }

    [[nodiscard]] std::string_view view() const noexcept {
        return {storage_.data(), size_};
    }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }

private:
    static constexpr std::string_view hex_digits = "0123456789abcdef";

    [[nodiscard]] std::size_t remaining() const noexcept {
        return storage_.size() - size_;
    }

    std::array<char, Capacity> storage_{};
    std::size_t size_{0};
};

} // namespace kwaque
