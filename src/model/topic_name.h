#pragma once

#include "src/base/result.h"
#include "src/model/identity.h"

#include <compare>
#include <cstddef>
#include <string>
#include <string_view>

namespace kwaque::model {

inline constexpr std::size_t topic_name_bytes_max = 249;

// One to 249 of the ASCII letters, digits, '.', '_' and '-', and not "." or
// "..", the names of a directory: none needs an escape in a path, a log line or
// a metric's label. Names are compared as bytes, so case counts.
[[nodiscard]] bool is_topic_name(std::string_view text) noexcept;

class topic_name final {
public:
    // Allocates for a long name, and throws when it cannot.
    [[nodiscard]] static result<topic_name> make(std::string_view text);

    [[nodiscard]] std::string_view text() const& noexcept { return text_; }
    std::string_view text() const&& = delete;

    bool operator==(const topic_name&) const = default;

private:
    explicit topic_name(std::string_view text)
      : text_(text) {}

    std::string text_;
};

// The names kept for the broker's own topics. Such a name is as good as any,
// and only a client may not give one.
inline constexpr std::string_view reserved_topic_prefix = "__kwaque";
[[nodiscard]] inline bool is_reserved(const topic_name& name) noexcept {
    return name.text().starts_with(reserved_topic_prefix);
}

// What a topic is found by: its name within its tenant, ordered by the tenant's
// octets and then the name's bytes. The name is borrowed.
struct name_key final {
    tenant_id tenant;
    std::string_view name;

    name_key(const tenant_id& of, const topic_name& named) noexcept
      : tenant(of)
      , name(named.text()) {}
    name_key(const tenant_id&, const topic_name&&) = delete;

    bool operator==(const name_key&) const noexcept = default;
    std::strong_ordering operator<=>(const name_key& other) const noexcept {
        if (tenant != other.tenant)
            return tenant.canonical_less(other.tenant)
                     ? std::strong_ordering::less
                     : std::strong_ordering::greater;
        return name <=> other.name;
    }
};

} // namespace kwaque::model
