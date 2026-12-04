#pragma once

#include "src/codec/cooperative.h"
#include "src/codec/digest.h"
#include "src/model/batch_identity.h"
#include "src/model/epoch.h"
#include "src/model/position.h"
#include "src/runtime/error.h"
#include "src/storage/completed_retry.h"
#include "src/storage/encoded_batch.h"
#include "src/storage/format_context.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/chunked_hash_map.hh>
#include <seastar/core/chunked_vector.hh>
#include <seastar/core/future.hh>

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace kwaque::storage {

// One batch a prefix's ring holds: its sequence, its digest and the span it
// was assigned, which with the prefix and the segment make its completed
// fact.
struct retry_entry final {
    model::batch_sequence sequence;
    codec::semantic_batch_digest digest;
    model::range_logical_span span;
    bool operator==(const retry_entry&) const noexcept = default;
};

// The newest batches of one prefix in one segment generation, oldest first,
// as many as the segment's retry depth: what its completed facts are made
// of. Its address is stable for the builder's lifetime, so an accepted
// request names its ring until it is published.
class retry_ring final {
public:
    retry_ring(const retry_ring&) = delete;
    retry_ring& operator=(const retry_ring&) = delete;
    [[nodiscard]] std::uint32_t size() const noexcept { return size_; }

private:
    friend class retry_summary_builder;
    friend class retry_summary_source;
    retry_ring(
      model::range_routing_epoch routing,
      std::vector<retry_entry> entries,
      std::uint8_t depth) noexcept
      : routing_(routing)
      , entries_(std::move(entries))
      , depth_(depth) {}
    // The i-th oldest batch it holds.
    [[nodiscard]] const retry_entry& at(std::uint32_t i) const noexcept {
        return entries_[(head_ + i) % depth_];
    }
    [[nodiscard]] const retry_entry& newest() const noexcept {
        return at(size_ - 1);
    }
    // The completed fact of its i-th oldest batch, a batch of `prefix` in
    // `segment`: absent only if the batch could not be one.
    [[nodiscard]] std::optional<completed_retry> fact(
      segment_context segment,
      const retry_prefix& prefix,
      std::uint32_t i) const noexcept;
    // The completed fact of its batch with `sequence`, if it holds it.
    [[nodiscard]] std::optional<completed_retry> find(
      segment_context segment,
      const retry_prefix& prefix,
      model::batch_sequence sequence) const noexcept;
    // A stream's binding never changes, so its routing epoch is kept once.
    model::range_routing_epoch routing_;
    // Reserved for the depth's entries, then written in place once full.
    std::vector<retry_entry> entries_;
    std::uint8_t depth_;
    // The newest sequence of its prefix whose group froze in the segment.
    std::optional<model::batch_sequence> frozen_;
    std::uint32_t size_{0}, head_{0};
    // Entries reserved for it in the segment's seal, at most the depth.
    std::uint32_t claimed_{0};
};

class retry_summary_source;

// Derives one segment generation's completed facts from its batches: for
// each prefix the last R published, R being the segment's retry depth. The
// append owner feeds it as it publishes each branch durable, in file order,
// and a recovered seal from the blocks its walk verifies, so a live seal and
// a recovered one of the same blocks hold the same facts. Nothing is
// evicted by time or by other prefixes: past ⌊maximum_object_entries / R⌋
// prefixes a new one is refused, which rolls the segment.
//
// Each prefix is admitted from the supplied budget when it is first seen, and
// a fact allocates nothing once its ring exists. The budget outlives the
// builder and the summary sealed from it.
class retry_summary_builder final {
public:
    [[nodiscard]] static runtime::result<retry_summary_builder>
    make(segment_context segment, std::uint8_t depth, workload_budget& budget);
    retry_summary_builder(retry_summary_builder&&) noexcept = default;
    retry_summary_builder&
    operator=(retry_summary_builder&&) noexcept = default;
    retry_summary_builder(const retry_summary_builder&) = delete;
    retry_summary_builder& operator=(const retry_summary_builder&) = delete;

    // The most prefixes one segment of this depth holds.
    [[nodiscard]] static std::uint32_t
    prefix_limit(std::uint8_t depth) noexcept;

    // The ring of `id`'s prefix, made with `routing` when the segment has
    // none yet: null when it already holds as many prefixes as its depth
    // allows. A prefix keeps the routing epoch it was made with
    // (wrong_context otherwise) and takes only sequences above the newest
    // whose group froze (invalid_argument otherwise); the caller orders the
    // ones not yet frozen. A new prefix's memory is admitted from the
    // budget; a refusal is the budget's error, and a native allocation
    // failure throws, with no effect. A prefix made here is the caller's
    // until keep() or drop(), and one is made at a time.
    [[nodiscard]] runtime::result<retry_ring*>
    admit(const model::batch_id& id, model::range_routing_epoch routing);
    // The prefix admit() made stays in the segment.
    void keep() noexcept;
    // The prefix admit() made, unless kept, goes with its memory: a request
    // refused after its admission leaves nothing.
    void drop() noexcept;
    // Whether one more batch of the ring's prefix, after `earlier` others of
    // it in the same group, takes an entry of the segment's seal: as long as
    // the prefix has fewer than the depth reserved.
    [[nodiscard]] bool
    opens_entry(const retry_ring& ring, std::uint32_t earlier) const noexcept {
        return ring.claimed_ + std::uint64_t{earlier} < depth_;
    }
    // A batch of the ring's prefix froze in the segment with `sequence`, in
    // file order, and its group reserved a seal entry for it when `entry`.
    void froze(retry_ring& ring, model::batch_sequence sequence, bool entry)
      const noexcept;
    // A batch of the ring's prefix was published durable, in file order: it
    // becomes the prefix's newest fact, and the oldest goes once the ring
    // holds the depth. Allocates nothing.
    void add(
      retry_ring& ring,
      model::batch_sequence sequence,
      codec::semantic_batch_digest digest,
      model::range_logical_span span) noexcept;

    // Feeds one verified block's batch, in file order. False when the
    // segment already holds as many prefixes as its depth allows. A batch
    // bound to another segment generation, a prefix's second routing epoch
    // and a sequence not above the prefix's newest are malformed_data.
    [[nodiscard]] runtime::result<bool>
    derive(const assigned_batch_info& batch);

    // The fact for `id`, if it is among its prefix's last R.
    [[nodiscard]] std::optional<completed_retry>
    find(const model::batch_id& id) const;
    // The newest fact of a prefix.
    [[nodiscard]] std::optional<completed_retry>
    last(const retry_prefix& prefix) const;
    // How many batches of a prefix it holds, at most the depth, and the
    // k-th oldest of them: none past that. No fact is made of it.
    [[nodiscard]] std::uint32_t size(const retry_prefix& prefix) const noexcept;
    [[nodiscard]] std::optional<retry_entry>
    at(const retry_prefix& prefix, std::uint32_t k) const noexcept;
    [[nodiscard]] std::uint32_t prefixes() const noexcept {
        return static_cast<std::uint32_t>(rings_.size());
    }
    [[nodiscard]] std::uint32_t facts() const noexcept { return facts_; }
    [[nodiscard]] std::uint8_t depth() const noexcept { return depth_; }
    [[nodiscard]] segment_context segment() const noexcept { return segment_; }

    // Every fact, in batch identity order, for a seal: the source takes the
    // builder's rings and sorts them; see retry_summary_source. Nothing is
    // allocated, and the builder is used up.
    [[nodiscard]] static seastar::future<runtime::result<retry_summary_source>>
    seal(retry_summary_builder builder, codec::cooperative_work& work);

private:
    friend class retry_summary_source;
    using ring_ptr = std::unique_ptr<retry_ring>;
    using ring_map = seastar::chunked_hash_map<retry_prefix, ring_ptr>;
    [[nodiscard]] const retry_ring*
    ring_of(const retry_prefix& prefix) const noexcept;
    retry_summary_builder(
      segment_context segment,
      std::uint8_t depth,
      workload_budget& budget) noexcept
      : segment_(segment)
      , budget_(&budget)
      , depth_(depth) {}
    [[nodiscard]] runtime::result<retry_ring*>
    open(const retry_prefix& prefix, model::range_routing_epoch routing);

    segment_context segment_;
    workload_budget* budget_;
    // Every kept ring's memory, grown one prefix at a time.
    std::optional<workload_reservation> held_;
    // The prefix admit() made and nobody has kept or dropped, with its memory.
    struct opening final {
        retry_prefix prefix;
        workload_reservation held;
    };
    std::optional<opening> opening_;
    ring_map rings_;
    std::uint32_t facts_{0};
    std::uint8_t depth_;
};

// A segment seal's completed facts, taken from a builder: once sorted,
// read(first,count) returns exactly that slice in batch identity order and
// replays it unchanged. It owns the builder's rings and their admitted
// memory, and answers the builder's lookups from the moment it takes them,
// while it sorts too.
class retry_summary_source final {
public:
    // The builder's rings, in no order yet; nothing is allocated, and the
    // builder is used up.
    [[nodiscard]] static retry_summary_source
    take(retry_summary_builder&& builder) noexcept;
    retry_summary_source(retry_summary_source&&) noexcept = default;
    retry_summary_source& operator=(retry_summary_source&&) noexcept = default;
    retry_summary_source(const retry_summary_source&) = delete;
    retry_summary_source& operator=(const retry_summary_source&) = delete;
    [[nodiscard]] std::uint32_t completed() const noexcept { return facts_; }
    // Sorts the prefixes in place, a bounded step for each unit of work
    // admitted, so no count of them stalls the shard. Nothing is allocated.
    // Once only, before the first read.
    [[nodiscard]] seastar::future<runtime::result<void>>
    sort(codec::cooperative_work& work);
    [[nodiscard]] bool sorted() const noexcept { return sorted_; }
    // The returned vector's capacity is exactly `count`.
    [[nodiscard]] seastar::future<runtime::result<std::vector<completed_retry>>>
    read(std::uint32_t first, std::uint32_t count, codec::cooperative_work&);

    // As the builder's: none of them moves where a read continues.
    [[nodiscard]] std::optional<completed_retry>
    find(const model::batch_id& id) const;
    [[nodiscard]] std::optional<completed_retry>
    last(const retry_prefix& prefix) const;
    [[nodiscard]] std::uint32_t size(const retry_prefix& prefix) const noexcept;
    [[nodiscard]] std::optional<retry_entry>
    at(const retry_prefix& prefix, std::uint32_t k) const noexcept;

private:
    friend class retry_summary_builder;
    using values = seastar::chunked_vector<
      std::pair<retry_prefix, std::unique_ptr<retry_ring>>>;
    retry_summary_source(
      segment_context segment,
      std::optional<workload_reservation> held,
      values rings,
      std::uint32_t facts) noexcept
      : segment_(segment)
      , held_(std::move(held))
      , rings_(std::move(rings))
      , facts_(facts) {}
    // A prefix's ring: by its order once sorted, and by looking at each
    // before.
    [[nodiscard]] const retry_ring*
    ring_of(const retry_prefix& prefix) const noexcept;

    segment_context segment_;
    std::optional<workload_reservation> held_;
    values rings_;
    std::uint32_t facts_{0};
    bool sorted_{false};
    // Where the next read continues: a prefix, a fact within its ring, and
    // that fact's place in the whole summary.
    std::size_t prefix_{0};
    std::uint32_t offset_{0}, next_{0};
};

// A seal's facts lent to the writer that seals them: whoever made the source
// keeps it, and it outlives the seal that reads it through this.
struct lent_retry_source final {
    retry_summary_source* source;
    [[nodiscard]] std::uint32_t completed() const noexcept {
        return source->completed();
    }
    [[nodiscard]] seastar::future<runtime::result<std::vector<completed_retry>>>
    read(
      std::uint32_t first, std::uint32_t count, codec::cooperative_work& work) {
        return source->read(first, count, work);
    }
};

// The completed facts storage keeps in memory of one segment, from whichever
// holds them: the builder its appends feed, or one a failed segment kept, or
// the source its seal reads. Borrowed until the next call into their owner;
// nothing here allocates.
class retry_facts final {
public:
    retry_facts() noexcept = default;
    explicit retry_facts(const retry_summary_builder& builder) noexcept
      : builder_(&builder) {}
    explicit retry_facts(const retry_summary_source& source) noexcept
      : source_(&source) {}
    [[nodiscard]] explicit operator bool() const noexcept {
        return builder_ != nullptr || source_ != nullptr;
    }
    [[nodiscard]] std::optional<completed_retry>
    find(const model::batch_id& id) const {
        if (builder_) return builder_->find(id);
        if (source_) return source_->find(id);
        return std::nullopt;
    }
    [[nodiscard]] std::optional<completed_retry>
    last(const retry_prefix& prefix) const {
        if (builder_) return builder_->last(prefix);
        if (source_) return source_->last(prefix);
        return std::nullopt;
    }
    [[nodiscard]] std::uint32_t
    size(const retry_prefix& prefix) const noexcept {
        if (builder_) return builder_->size(prefix);
        if (source_) return source_->size(prefix);
        return 0;
    }
    [[nodiscard]] std::optional<retry_entry>
    at(const retry_prefix& prefix, std::uint32_t k) const noexcept {
        if (builder_) return builder_->at(prefix, k);
        if (source_) return source_->at(prefix, k);
        return std::nullopt;
    }

private:
    const retry_summary_builder* builder_{nullptr};
    const retry_summary_source* source_{nullptr};
};

} // namespace kwaque::storage
