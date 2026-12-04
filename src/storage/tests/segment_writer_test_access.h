#pragma once

#include "src/runtime/file.h"
#include "src/runtime/time.h"
#include "src/storage/segment_writer.h"

#include <cstddef>
#include <cstdint>
#include <utility>

namespace kwaque::storage {
class segment_writer_test_access final {
public:
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static runtime::file& data(segment_writer<Backend, Owner, Clock>& writer) {
        return writer.data_.value();
    }
    // Ordinary writes completed so far, and how many of them the last flush
    // covered.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::pair<std::uint64_t, std::uint64_t>
    plain_writes(const segment_writer<Backend, Owner, Clock>& writer) {
        return {writer.plain_writes_, writer.flushed_plain_writes_};
    }
    // Whether an extension of its window is in flight, holding its zero
    // chunk and what its writes stage.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static bool extending(const segment_writer<Backend, Owner, Clock>& writer) {
        return writer.extension_.has_value();
    }
    // Calls inside its operations, which its close and its seal wait for.
    template<
      runtime::file_system_backend Backend,
      typename Owner,
      runtime::monotonic_clock Clock>
    static std::size_t
    operations(const segment_writer<Backend, Owner, Clock>& writer) {
        return writer.operations_.get_count();
    }
};
} // namespace kwaque::storage
