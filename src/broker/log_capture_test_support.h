#pragma once

#include <seastar/util/log.hh>

#include <cstddef>
#include <iostream>
#include <mutex>
#include <ostream>
#include <streambuf>
#include <string>
#include <string_view>

namespace kwaque::broker::testing {

// Keeps what this process logs while it lives, for a case that checks the
// lines. Every shard's logger writes the one stream from its own thread, each
// line in one write: the buffer takes each write whole under its lock. The
// stream's own state is set before it is shared, so a write stores only what
// is already there.
class log_capture final {
public:
    log_capture() {
        stream_.fill(' ');
        stream_.width(0);
        seastar::logger::set_ostream(stream_);
        seastar::logger::set_ostream_enabled(true);
    }
    ~log_capture() { seastar::logger::set_ostream(std::cerr); }
    log_capture(const log_capture&) = delete;
    log_capture& operator=(const log_capture&) = delete;

    [[nodiscard]] std::string text() const { return buffer_.text(); }
    [[nodiscard]] std::size_t count(std::string_view part) const {
        const auto said = text();
        std::size_t found = 0;
        for (auto at = said.find(part); at != std::string::npos;
             at = said.find(part, at + part.size()))
            ++found;
        return found;
    }

private:
    // No put area: each write reaches xsputn() or overflow(), whole, under the
    // lock.
    class locked_buffer final : public std::streambuf {
    public:
        [[nodiscard]] std::string text() const {
            const std::lock_guard held{mutex_};
            return text_;
        }

    protected:
        std::streamsize
        xsputn(const char* bytes, std::streamsize count) override {
            const std::lock_guard held{mutex_};
            text_.append(bytes, static_cast<std::size_t>(count));
            return count;
        }
        int_type overflow(int_type character) override {
            if (traits_type::eq_int_type(character, traits_type::eof()))
                return traits_type::not_eof(character);
            const std::lock_guard held{mutex_};
            text_.push_back(traits_type::to_char_type(character));
            return character;
        }

    private:
        mutable std::mutex mutex_;
        std::string text_;
    };

    locked_buffer buffer_;
    std::ostream stream_{&buffer_};
};

} // namespace kwaque::broker::testing
