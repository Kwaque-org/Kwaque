#pragma once

#include "src/storage/local_append.h"
#include "src/storage/segment_seal.h"

namespace kwaque::storage {
// What a test reads of an engine's owners, tells it of a durable checkpoint, or
// reports into it as one of its owners does.
class local_engine_test_access final {
public:
    template<typename Engine>
    static void
    checkpointed(Engine& engine, const checkpoint_mark& told) noexcept {
        engine.checkpointed(told);
    }
    template<typename Engine>
    static auto* decisions(const Engine& engine) noexcept {
        return engine.decisions_.get();
    }
    template<typename Engine>
    static auto* wal(const Engine& engine) noexcept {
        return engine.writer_.get();
    }
    template<typename Engine>
    static auto* control(const Engine& engine) noexcept {
        return engine.control_.get();
    }
    // Whether files its WAL is short of are made again now.
    template<typename Engine>
    static bool remaking(const Engine& engine) noexcept {
        return engine.remaking_ && !engine.remaking_->available();
    }
    // `failure` as one of the engine's owners reports it: into the engine's
    // one entry for them, which keeps the engine's order (the segment's
    // table, the failures sink, then the device table).
    template<typename Engine>
    static void
    failed(Engine& engine, const local_storage_failure& failure) noexcept {
        engine.failed_storage(failure);
    }
};
} // namespace kwaque::storage
