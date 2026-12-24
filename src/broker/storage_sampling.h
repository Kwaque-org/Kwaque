#pragma once

#include "src/base/logging.h"
#include "src/broker/device_states.h"
#include "src/broker/fatal_action.h"
#include "src/broker/storage_stage.h"
#include "src/runtime/cross_shard.h"
#include "src/runtime/deadlines.h"
#include "src/runtime/error.h"
#include "src/runtime/file.h"
#include "src/runtime/first_failure.h"
#include "src/runtime/shard_affinity.h"
#include "src/storage/local_store_config.h"
#include "src/storage/space_sampler.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/smp.hh>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace kwaque::broker {

// The space sampler's internal failure: passes in a row that threw end the
// process as a defect, through the invariant path.
[[noreturn]] inline void end_space_sampling(
  fatal_action& fatal,
  const runtime::first_failure& why,
  std::uint32_t passes) noexcept {
    fatal_report report;
    report.cause = fatal_cause::defect;
    report.reason = "sampler";
    report.shard = seastar::this_shard_id();
    if (why.error()) report.error = *why.error();
    log::broker().error("storage space sampler failed passes={}", passes);
    fatal.end(report);
}

// The process's one space sampler, on the stage's owner shard, made once
// every shard's engine started and stopped before any stops: it reads each
// pool's filesystem once a period and hands every shard its shares. Its
// passes, and so every ask and hand they send, run in the consensus-critical
// class's scheduling group and through its service group: a share gone stale
// stops every creation on every shard, as a missed lease would. Three passes
// in a row that throw end the process as a defect.
template<typename Context>
class storage_sampling final : public runtime::shard_affine {
    static_assert(storage_shard_context<Context>);

public:
    using sampler_type = storage::space_sampler;

    storage_sampling(
      const storage_stage_setup<Context>* setup,
      seastar::scheduling_group group,
      seastar::smp_service_group service,
      storage::space_sampler_config config) noexcept
      : setup_(setup)
      , group_(group)
      , service_(service)
      , config_(config) {}
    storage_sampling(const storage_sampling&) = delete;
    storage_sampling& operator=(const storage_sampling&) = delete;
    // The view reads no sampler that is gone.
    ~storage_sampling() {
        if (setup_->view) setup_->view->sampled_by(nullptr);
    }

    // Makes the sampler and samples once: every shard holds its shares
    // before this returns, so no creation is refused for want of a first
    // sample. A first pass that threw or left a pool unsampled fails the
    // start, as a disk that cannot be read at start fails it.
    seastar::future<> start() {
        assert_current();
        auto* context = setup_->contexts.at(seastar::this_shard_id());
        auto made = sampler_type::make(
          sampler_type::providers{
            .pools = std::span<const runtime::file_path>{setup_->pool_paths},
            .filesystems
            = std::span<const std::uint64_t>{setup_->pool_filesystems},
            .shards = static_cast<std::uint32_t>(
              seastar::this_smp_shard_count()),
            .group = group_,
            .space = [this](std::size_t pool) { return read(pool); },
            .owed = [this](std::uint32_t shard) { return ask(shard); },
            .hand =
              [this](std::uint32_t shard, sampler_type::pool_shares shares) {
                  return hand(shard, shares);
              },
            .failed =
              [this](const runtime::first_failure& why) noexcept {
                  defect(why);
              }},
          config_);
        if (!made)
            throw storage_start_failed(
              "the space sampler refused its configuration: "
              + error_text(made.error()));
        sampler_ = std::move(*made);
        if (setup_->view) setup_->view->sampled_by(sampler_.get());
        const auto started = co_await sampler_->start(
          runtime::deadlines_handle{context->deadlines()});
        if (!started)
            throw storage_start_failed(
              "the first space sample failed: " + error_text(started.error()));
        // A pool left unsampled with a device still serving fails the start,
        // as a disk that cannot be read at start fails it; one whose every
        // device the start set aside is no reason to.
        for (std::size_t pool = 0; pool != setup_->pool_paths.size(); ++pool)
            if (!sampler_->last(pool).sampled && live(pool))
                throw storage_start_failed(
                  "the first space sample could not read "
                  + setup_->pool_paths[pool].value());
        log::broker().info(
          "storage space sampled pools={} failures={}",
          setup_->pool_paths.size(),
          sampler_->sample_failures());
    }
    // Ends the sampling and joins it; the shares then go stale.
    seastar::future<> stop() {
        assert_current();
        if (sampler_) co_await sampler_->stop();
        if (setup_->view) setup_->view->sampled_by(nullptr);
        sampler_.reset();
    }
    [[nodiscard]] const sampler_type* sampler() const noexcept {
        assert_current();
        return sampler_.get();
    }

private:
    // The devices of a pool this shard has not set aside, in identity order.
    [[nodiscard]] std::vector<const storage::local_device_spec*>
    serving(std::size_t pool) const {
        std::vector<const storage::local_device_spec*> found;
        const auto* stage = setup_->stages[seastar::this_shard_id()];
        for (std::size_t i = 0; i != setup_->specs.size(); ++i) {
            const auto& spec = setup_->specs[i];
            if (spec.directory.device != setup_->pool_filesystems[pool])
                continue;
            if (
              stage != nullptr && i < stage->devices().count
              && stage->devices().devices[i].aside)
                continue;
            found.push_back(&spec);
        }
        std::sort(found.begin(), found.end(), [](const auto* a, const auto* b) {
            return a->owner.device().canonical_less(b->owner.device());
        });
        return found;
    }
    [[nodiscard]] bool live(std::size_t pool) const {
        return !serving(pool).empty();
    }
    // A pool's filesystem, read through the root of each device on it still
    // serving, until one answers: one device's root gone leaves the others'
    // filesystem sampled. Nothing is read for a pool whose every device this
    // shard set aside.
    seastar::future<sampler_type::space_read> read(std::size_t pool) {
        auto& files
          = setup_->contexts.at(seastar::this_shard_id())->file_system();
        sampler_type::space_read last;
        for (const auto* spec : serving(pool)) {
            last = co_await files.space(spec->root);
            if (*last) co_return last;
        }
        co_return last;
    }
    seastar::future<runtime::result<sampler_type::owed_bytes>>
    ask(std::uint32_t shard) {
        const auto answer = co_await runtime::invoke_on_owner(
          setup_->owners.at(shard),
          service_,
          [](space_ask<Context> asked) noexcept {
              auto* stage = asked.setup->stages[seastar::this_shard_id()];
              return stage ? stage->space_owed() : space_answer{};
          },
          space_ask<Context>{setup_});
        // What the shard last told of its devices changes their broker-wide
        // state here, on the sampler's shard: no message of its own.
        if (setup_->view) setup_->view->shard_told(shard, answer.told);
        co_return answer.owed;
    }
    seastar::future<>
    hand(std::uint32_t shard, const sampler_type::pool_shares& shares) {
        // Every answer of the pass is in before its first hand.
        if (shard == 0 && setup_->view)
            setup_->view->judge(Context::clock_type::now());
        return runtime::invoke_on_owner(
          setup_->owners.at(shard),
          service_,
          [](space_hand<Context> handed) noexcept {
              if (auto* stage = handed.setup->stages[seastar::this_shard_id()])
                  stage->space_handed(handed.shares);
          },
          space_hand<Context>{setup_, shares});
    }
    void defect(const runtime::first_failure& why) noexcept {
        end_space_sampling(
          setup_->fatal, why, sampler_ ? sampler_->failed_passes() : 0);
    }

    const storage_stage_setup<Context>* setup_;
    seastar::scheduling_group group_;
    seastar::smp_service_group service_;
    storage::space_sampler_config config_;
    std::unique_ptr<sampler_type> sampler_;
};

} // namespace kwaque::broker
