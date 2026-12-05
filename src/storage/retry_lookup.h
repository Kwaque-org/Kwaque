#pragma once

#include "src/base/error.h"
#include "src/base/units.h"
#include "src/codec/cooperative.h"
#include "src/codec/limits.h"
#include "src/model/batch_identity.h"
#include "src/runtime/error.h"
#include "src/storage/completed_retry.h"
#include "src/storage/local_generation.h"
#include "src/storage/local_paths.h"
#include "src/storage/local_root.h"
#include "src/storage/page_cache.h"
#include "src/storage/page_ref.h"
#include "src/storage/sealed_format.h"
#include "src/storage/workload_budget.h"

#include <seastar/core/abort_source.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/shared_ptr.hh>

#include <algorithm>
#include <concepts>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

namespace kwaque::storage {

struct retry_page_span final {
    model::batch_id first, last;
    std::uint32_t entries{0};
};

// Each page's first and last batch identity, in page order, built by reading
// every page once: one span per page, a fixed admitted table.
class retry_page_directory final {
public:
    [[nodiscard]] static runtime::result<retry_page_directory>
    make(workload_budget& budget, std::uint32_t pages);
    // Under an allowance already held; refused when it cannot hold it.
    [[nodiscard]] static runtime::result<retry_page_directory> make(
      const workload_budget& budget,
      workload_reservation held,
      std::uint32_t pages);
    // The same, admitted by whoever keeps it, as a cache charges a value.
    [[nodiscard]] static runtime::result<retry_page_directory>
    make(std::uint32_t pages);
    // One span a page, and one for a root with none.
    [[nodiscard]] static constexpr byte_count
    bytes(std::uint32_t pages) noexcept {
        return byte_count{
          std::max<std::uint64_t>(pages, 1) * sizeof(retry_page_span)};
    }
    [[nodiscard]] static runtime::result<byte_count>
    charge(const workload_budget& budget, std::uint32_t pages) noexcept;
    retry_page_directory(retry_page_directory&&) noexcept = default;
    retry_page_directory& operator=(retry_page_directory&&) noexcept = default;
    retry_page_directory(const retry_page_directory&) = delete;
    retry_page_directory& operator=(const retry_page_directory&) = delete;

    // The next page in ordinal order; it must begin after the previous one
    // ended.
    [[nodiscard]] runtime::result<void>
    add(std::span<const completed_retry> entries);
    [[nodiscard]] runtime::result<void> add(const retry_page_span& page);
    [[nodiscard]] std::uint32_t pages() const noexcept {
        return static_cast<std::uint32_t>(spans_.size());
    }
    [[nodiscard]] bool complete() const noexcept {
        return spans_.size() == expected_;
    }
    // The one page that can hold `id`: the last page that begins at or before
    // it, unless that page ends before it. Nothing before the first page,
    // between two pages or after the last.
    [[nodiscard]] std::optional<std::uint32_t>
    find(const model::batch_id& id) const noexcept;
    // The page holding the greatest entry at or below `id`: the last page that
    // begins at or before it, wherever that page ends. Nothing before the
    // first page.
    [[nodiscard]] std::optional<std::uint32_t>
    floor(const model::batch_id& id) const noexcept;
    [[nodiscard]] const retry_page_span&
    span(std::uint32_t ordinal) const noexcept {
        return spans_[ordinal];
    }
    // Lets go of what it was admitted for: whoever keeps it from now on
    // charges it.
    void unadmit() noexcept { held_.reset(); }

private:
    retry_page_directory(
      std::optional<workload_reservation> held, std::uint32_t expected) noexcept
      : held_(std::move(held))
      , expected_(expected) {}
    // Declared first: released after the table it admitted.
    std::optional<workload_reservation> held_;
    std::vector<retry_page_span> spans_;
    std::uint32_t expected_;
};

[[nodiscard]] const completed_retry* find_completed_retry(
  std::span<const completed_retry> entries, const model::batch_id& id) noexcept;
[[nodiscard]] const completed_retry* find_completed_retry_floor(
  std::span<const completed_retry> entries, const model::batch_id& id) noexcept;

// Opening reads each page once and keeps only their directory; a lookup then
// reads at most one page. Retention is the owner's decision.
class retry_root_reader final {
public:
    [[nodiscard]] static seastar::future<runtime::result<retry_root_reader>>
    open(
      local_root_pin pin,
      workload_budget& budget,
      codec::cooperative_work& work);
    retry_root_reader(retry_root_reader&&) noexcept = default;
    retry_root_reader& operator=(retry_root_reader&&) noexcept = delete;
    retry_root_reader(const retry_root_reader&) = delete;
    retry_root_reader& operator=(const retry_root_reader&) = delete;

    [[nodiscard]] local_root_reference reference() const {
        return pin_.reference();
    }
    [[nodiscard]] std::uint32_t facts() const noexcept { return facts_; }
    [[nodiscard]] std::uint32_t pages() const noexcept {
        return directory_.pages();
    }
    // Pages read so far, the directory's included.
    [[nodiscard]] std::uint64_t pages_read() const noexcept { return read_; }

    [[nodiscard]] seastar::future<
      runtime::result<std::optional<completed_retry>>>
    find(model::batch_id id, codec::cooperative_work& work);
    // The greatest stored entry at or below the stream's largest identity.
    [[nodiscard]] seastar::future<
      runtime::result<std::optional<completed_retry>>>
    find_stream_last(retry_prefix prefix, codec::cooperative_work& work);
    [[nodiscard]] seastar::future<runtime::result<local_retry_page>>
    page(std::uint32_t ordinal, codec::cooperative_work& work);

private:
    retry_root_reader(
      local_root_pin pin,
      retry_page_directory directory,
      std::uint32_t facts,
      std::uint64_t read) noexcept
      : pin_(std::move(pin))
      , directory_(std::move(directory))
      , facts_(facts)
      , read_(read) {}
    local_root_pin pin_;
    retry_page_directory directory_;
    std::uint32_t facts_;
    std::uint64_t read_;
};

// One pinned generation's sealed retry summary. Results are returned as
// stored, with their original binding and acknowledgement generation.
class completed_retry_lookup final {
public:
    [[nodiscard]] static seastar::future<
      runtime::result<completed_retry_lookup>>
    open(
      const local_generation_pin& generation,
      workload_budget& budget,
      codec::cooperative_work& work);
    completed_retry_lookup(completed_retry_lookup&&) noexcept = default;
    completed_retry_lookup&
    operator=(completed_retry_lookup&&) noexcept = delete;
    completed_retry_lookup(const completed_retry_lookup&) = delete;
    completed_retry_lookup& operator=(const completed_retry_lookup&) = delete;

    [[nodiscard]] std::optional<retry_root_reader>& summary() & noexcept {
        return summary_;
    }
    [[nodiscard]] std::uint32_t facts() const noexcept {
        return summary_ ? summary_->facts() : 0U;
    }
    [[nodiscard]] std::uint64_t pages_read() const noexcept {
        return summary_ ? summary_->pages_read() : 0U;
    }

    [[nodiscard]] seastar::future<
      runtime::result<std::optional<completed_retry>>>
    find(model::batch_id id, codec::cooperative_work& work);
    [[nodiscard]] seastar::future<
      runtime::result<std::optional<completed_retry>>>
    find_stream_last(retry_prefix prefix, codec::cooperative_work& work);

    // visit returns false to stop; the result says whether the walk finished.
    template<typename Visit>
    [[nodiscard]] seastar::future<runtime::result<bool>>
    enumerate(Visit visit, codec::cooperative_work& work) {
        if (!summary_) co_return true;
        for (std::uint32_t ordinal = 0; ordinal != summary_->pages();
             ++ordinal) {
            auto page = co_await summary_->page(ordinal, work);
            if (!page) co_return runtime::failure(page.error());
            for (const auto& fact : page->entries())
                if (!visit(fact)) co_return false;
        }
        co_return true;
    }

private:
    explicit completed_retry_lookup(
      std::optional<retry_root_reader> summary) noexcept
      : summary_(std::move(summary)) {}
    std::optional<retry_root_reader> summary_;
};

// No summary (storage holds no facts for the generation), no fact, or the
// fact.
enum class retry_answer_state : std::uint8_t {
    no_summary,
    absent,
    fact,
};
// Which holder of a generation's facts answered.
enum class retry_holder : std::uint8_t {
    none,
    appending,
    failed,
    sealing,
    sealed,
};
struct retry_answer final {
    retry_answer_state state{retry_answer_state::no_summary};
    std::optional<completed_retry> fact;
    retry_holder from{retry_holder::none};
};

// Shared by lookups in flight, so it stays put until the last returns. Pins no
// root: a load pins it while it reads.
struct cached_retry_summary final {
    explicit cached_retry_summary(local_root_reference root)
      : reference(root)
      , pages(
          std::make_unique<cache_slot<retry_page>[]>(root.pages().value())) {}
    // Lets every value go. One that is held lives on with whoever holds it.
    void drop() noexcept {
        for (std::uint32_t page = 0; page < reference.pages().value(); ++page)
            pages[page].drop();
        directory.drop();
    }
    local_root_reference reference;
    cache_slot<retry_page_directory> directory;
    std::unique_ptr<cache_slot<retry_page>[]> pages;
    // Pages its loads read, the directory's included.
    std::uint64_t read{0};
};

// pin() pins the root for one load. Copied into each load.
template<typename Root>
concept retry_root_source
  = std::is_nothrow_move_constructible_v<Root>
    && std::is_copy_constructible_v<Root> && requires(const Root& root) {
           { root.pin() } -> std::same_as<runtime::result<local_root_pin>>;
       };

// Lookups through the page cache: the directory and each page load once for
// everyone who asks meanwhile. A value the cache has no room for is read under
// `lender`'s reservation. `caller` releases its caller alone.
class sealed_retry_lookup final {
public:
    template<retry_root_source Root>
    [[nodiscard]] static seastar::future<runtime::result<retry_answer>> find(
      page_cache& cache,
      workload_budget& lender,
      codec::limits policy,
      seastar::lw_shared_ptr<cached_retry_summary> held,
      Root root,
      model::batch_id id,
      seastar::abort_source& caller) {
        using output = runtime::result<retry_answer>;
        auto routes = co_await directory_of(
          cache, lender, policy, held, root, caller);
        if (!routes) co_return output{runtime::failure(routes.error())};
        const auto ordinal = (*routes)->find(id);
        if (!ordinal) co_return output{absent()};
        auto page = co_await page_of(
          cache, lender, policy, held, **routes, *ordinal, root, caller);
        if (!page) co_return output{runtime::failure(page.error())};
        const auto* found = find_completed_retry((*page)->entries(), id);
        if (!found) co_return output{absent()};
        co_return output{
          retry_answer{retry_answer_state::fact, *found, retry_holder::sealed}};
    }

    template<retry_root_source Root>
    [[nodiscard]] static seastar::future<runtime::result<retry_answer>>
    find_stream_last(
      page_cache& cache,
      workload_budget& lender,
      codec::limits policy,
      seastar::lw_shared_ptr<cached_retry_summary> held,
      Root root,
      retry_prefix prefix,
      seastar::abort_source& caller) {
        using output = runtime::result<retry_answer>;
        const auto probe = model::batch_id::make(
          prefix.producer,
          prefix.epoch,
          prefix.stream,
          model::batch_sequence{std::numeric_limits<std::uint64_t>::max()});
        if (!probe)
            co_return output{
              runtime::failure(detail::path_error(errc::invalid_argument))};
        auto routes = co_await directory_of(
          cache, lender, policy, held, root, caller);
        if (!routes) co_return output{runtime::failure(routes.error())};
        const auto ordinal = (*routes)->floor(*probe);
        if (!ordinal) co_return output{absent()};
        auto page = co_await page_of(
          cache, lender, policy, held, **routes, *ordinal, root, caller);
        if (!page) co_return output{runtime::failure(page.error())};
        const auto* found = find_completed_retry_floor(
          (*page)->entries(), *probe);
        // A neighbour's entry is never the answer.
        if (!found || retry_prefix::of(found->id()) != prefix)
            co_return output{absent()};
        co_return output{
          retry_answer{retry_answer_state::fact, *found, retry_holder::sealed}};
    }

    [[nodiscard]] static runtime::result<byte_count>
    directory_charge(const page_cache& cache, std::uint32_t pages) noexcept {
        return cache.allocation_charge(retry_page_directory::bytes(pages));
    }
    [[nodiscard]] static runtime::result<byte_count>
    page_charge(const page_cache& cache, std::uint32_t entries) noexcept {
        return cache.allocation_charge(
          byte_count{std::uint64_t{entries} * sizeof(completed_retry)});
    }

private:
    [[nodiscard]] static retry_answer absent() noexcept {
        return {retry_answer_state::absent, std::nullopt, retry_holder::sealed};
    }

    template<retry_root_source Root>
    static seastar::future<runtime::result<cache_ref<retry_page_directory>>>
    directory_of(
      page_cache& cache,
      workload_budget& lender,
      codec::limits policy,
      const seastar::lw_shared_ptr<cached_retry_summary>& held,
      const Root& root,
      seastar::abort_source& caller) {
        using output = runtime::result<cache_ref<retry_page_directory>>;
        if (auto kept = held->directory.get())
            co_return output{std::move(kept)};
        const auto priced = directory_charge(
          cache, held->reference.pages().value());
        if (!priced) co_return output{runtime::failure(priced.error())};
        co_return co_await held->directory.fetch_or_lend(
          cache,
          *priced,
          directory_loader(cache, held, root, policy),
          caller,
          lender);
    }
    template<retry_root_source Root>
    static seastar::future<runtime::result<cache_ref<retry_page>>> page_of(
      page_cache& cache,
      workload_budget& lender,
      codec::limits policy,
      const seastar::lw_shared_ptr<cached_retry_summary>& held,
      const retry_page_directory& directory,
      std::uint32_t ordinal,
      const Root& root,
      seastar::abort_source& caller) {
        using output = runtime::result<cache_ref<retry_page>>;
        if (auto kept = held->pages[ordinal].get())
            co_return output{std::move(kept)};
        const auto charge = page_charge(cache, directory.span(ordinal).entries);
        if (!charge) co_return output{runtime::failure(charge.error())};
        co_return co_await held->pages[ordinal].fetch_or_lend(
          cache,
          *charge,
          page_loader(held, ordinal, root, policy),
          caller,
          lender);
    }

    // Each owns what it reads through: no caller's leaving ends it.
    template<retry_root_source Root>
    [[nodiscard]] static auto directory_loader(
      page_cache& cache,
      const seastar::lw_shared_ptr<cached_retry_summary>& held,
      const Root& root,
      codec::limits policy) {
        return
          [cache = &cache, held, root, policy](seastar::abort_source& stop) {
              return load_directory(*cache, held, root, policy, stop);
          };
    }
    template<retry_root_source Root>
    [[nodiscard]] static auto page_loader(
      const seastar::lw_shared_ptr<cached_retry_summary>& held,
      std::uint32_t ordinal,
      const Root& root,
      codec::limits policy) {
        return [held, ordinal, root, policy](seastar::abort_source& stop) {
            return load_page(held, ordinal, root, policy, stop);
        };
    }

    // Reads and checks every page once; keeps the directory, and pages with
    // room.
    template<retry_root_source Root>
    static seastar::future<runtime::result<retry_page_directory>>
    load_directory(
      page_cache& cache,
      seastar::lw_shared_ptr<cached_retry_summary> held,
      Root root,
      codec::limits policy,
      seastar::abort_source& stop) {
        using output = runtime::result<retry_page_directory>;
        codec::cooperative_work work{policy, stop};
        auto pinned = root.pin();
        if (!pinned) co_return output{runtime::failure(pinned.error())};
        const auto* summary = std::get_if<sealed_footer>(&pinned->metadata());
        if (!summary || pinned->reference() != held->reference)
            co_return output{
              runtime::failure(detail::path_error(errc::wrong_context))};
        const auto pages = held->reference.pages().value();
        auto directory = retry_page_directory::make(pages);
        if (!directory) co_return output{runtime::failure(directory.error())};
        std::uint64_t counted = 0;
        for (std::uint32_t ordinal = 0; ordinal != pages; ++ordinal) {
            auto page = co_await pinned->read_retries(
              page_ordinal::make(ordinal).value(), work);
            if (!page) co_return output{runtime::failure(page.error())};
            ++held->read;
            if (auto added = directory->add(page->entries()); !added)
                co_return output{runtime::failure(added.error())};
            counted += page->entries().size();
            auto& place = held->pages[ordinal];
            if (!place.empty()) continue;
            const auto charge = page_charge(
              cache, static_cast<std::uint32_t>(page->entries().size()));
            if (!charge) continue;
            if (auto led = place.lead(cache, *charge))
                std::move(*led).publish(std::move(page->value));
        }
        if (counted != summary->retry_count())
            co_return output{
              runtime::failure(detail::path_error(errc::malformed_data))};
        co_return output{std::move(*directory)};
    }
    template<retry_root_source Root>
    static seastar::future<runtime::result<retry_page>> load_page(
      seastar::lw_shared_ptr<cached_retry_summary> held,
      std::uint32_t ordinal,
      Root root,
      codec::limits policy,
      seastar::abort_source& stop) {
        using output = runtime::result<retry_page>;
        codec::cooperative_work work{policy, stop};
        // The read's allowance and its pin of the root end with this frame:
        // what is kept is the entries alone.
        auto pinned = root.pin();
        if (!pinned) co_return output{runtime::failure(pinned.error())};
        if (pinned->reference() != held->reference)
            co_return output{
              runtime::failure(detail::path_error(errc::wrong_context))};
        auto page = co_await pinned->read_retries(
          page_ordinal::make(ordinal).value(), work);
        if (!page) co_return output{runtime::failure(page.error())};
        ++held->read;
        co_return output{std::move(page->value)};
    }
};

} // namespace kwaque::storage
