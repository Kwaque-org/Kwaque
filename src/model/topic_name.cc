#include "src/model/topic_name.h"

#include "src/base/error.h"

#include <algorithm>

namespace kwaque::model {

bool is_topic_name(std::string_view text) noexcept {
    if (text.empty() || text.size() > topic_name_bytes_max) return false;
    if (text == "." || text == "..") return false;
    return std::ranges::all_of(text, [](char at) noexcept {
        return (at >= 'a' && at <= 'z') || (at >= 'A' && at <= 'Z')
               || (at >= '0' && at <= '9') || at == '.' || at == '_'
               || at == '-';
    });
}

result<topic_name> topic_name::make(std::string_view text) {
    if (!is_topic_name(text)) return failure(errc::invalid_argument);
    return topic_name{text};
}

} // namespace kwaque::model
