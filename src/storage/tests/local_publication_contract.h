#pragma once

#include "src/runtime/testing/contracts/file_system_contract.h"
#include "src/storage/local_publication.h"

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/util/alloc_failure_injector.hh>

#include <array>
#include <cstdint>
#include <exception>
#include <new>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <type_traits>

namespace kwaque::storage::testing {
namespace publication_contract {
using runtime::testing::file_system_contract_detail::require;
using runtime::testing::file_system_contract_detail::take;
template<typename T>
T take(kwaque::result<T> value) {
    if (!value) throw std::system_error(value.error());
    if constexpr (!std::is_void_v<T>) return std::move(*value);
}
template<typename Id>
Id identity(std::uint8_t value) {
    std::array<std::uint8_t, 16> bytes{};
    bytes.fill(value);
    return Id::make(bytes).value();
}
inline local_store_context owner() {
    return local_store_context::make(
             identity<model::cluster_id>(1),
             identity<model::broker_id>(2),
             identity<device_store_id>(3),
             0)
      .value();
}
inline local_publication_generation generation(std::uint64_t value) {
    return local_publication_generation::make(value).value();
}
inline bytes::fragmented_buffer payload(char c) {
    return bytes::fragmented_buffer::copy_of(std::string(4096, c)).value();
}
template<runtime::file_system_backend Files, typename Driver>
seastar::future<> check_contents(
  Files& files, runtime::file_path path, Driver drive, char expected) {
    auto file = take(co_await drive.lifecycle(files.open(path, {})));
    runtime::first_failure first;
    try {
        auto data = take(
          co_await drive.lifecycle(
            file.read(runtime::file_position{}, byte_count{4096})));
        require(
          data.data().content_equals(std::string(4096, expected)),
          "published bytes differ");
    } catch (...) {
        first.observe(std::current_exception());
    }
    first.observe(co_await drive.lifecycle(file.close()));
    take(first.outcome());
}

template<runtime::file_system_backend Files, typename Driver>
seastar::future<> run(
  Files& files,
  workload_budget& budget,
  runtime::file_path root,
  Driver drive) {
    take(co_await drive.lifecycle(files.create_directories(root)));
    auto parent = root.value().substr(0, root.value().rfind('/'));
    take(
      co_await drive.lifecycle(files.sync_directory(
        take(runtime::file_path::make(parent.empty() ? "/" : parent)))));
    auto name = take(runtime::file_name::make("control"));
    const auto path = take(local_child_path(root, name));
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    local_file_publisher<Files> create{
      files,
      budget,
      {owner(), root, root, name, runtime::file_rename_policy::no_replace, {}}};
    runtime::first_failure failed;
    try {
        auto made = co_await drive.lifecycle(
          create.publish({owner(), generation(1), {}}, payload('a'), work));
        take(made.failure.outcome());
        require(
          budget.snapshot().tasks == 1 && budget.snapshot().handles == 2,
          "retained outcome lost its admission owner");
        require(
          made.stage == local_publication_stage::directory_synced
            && made.disposition == local_publication_disposition::durable,
          "publication did not establish namespace barrier");
        require(
          !made.temporary_may_exist,
          "durable publication retained a temp name");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(co_await drive.lifecycle(create.close()));
    take(failed.outcome());
    co_await check_contents(files, path, drive, 'a');

    auto collision_path = take(local_child_path(
      root, take(local_temporary_name(name, generation(2), 0))));
    auto collision = take(
      co_await drive.lifecycle(files.open(
        collision_path,
        {.access = runtime::file_access::read_write,
         .create = true,
         .exclusive = true})));
    take(co_await drive.lifecycle(collision.close()));
    local_file_publisher<Files> replace{
      files,
      budget,
      {owner(),
       root,
       root,
       name,
       runtime::file_rename_policy::replace,
       generation(1)}};
    try {
        auto stale = co_await drive.lifecycle(
          replace.publish({owner(), generation(2), {}}, payload('x'), work));
        require(
          stale.failure.error()
            && stale.failure.error()->code() == errc::wrong_context,
          "stale snapshot accepted");
        auto updated = co_await drive.lifecycle(replace.publish(
          {owner(), generation(2), generation(1)}, payload('b'), work));
        take(updated.failure.outcome());
        require(
          updated.disposition == local_publication_disposition::durable,
          "replacement lost its barrier");
        require(
          updated.temporary && updated.temporary->value().ends_with("-01"),
          "exclusive collision did not advance bounded attempt");
        require(
          take(co_await drive.lifecycle(files.exists(collision_path))),
          "collision was removed");
        abort.request_abort();
        auto canceled = co_await drive.lifecycle(replace.publish(
          {owner(), generation(3), generation(2)}, payload('c'), work));
        require(
          canceled.failure.error()
            && canceled.failure.error()->code() == errc::aborted,
          "pre-effect abort was ignored");
        require(
          canceled.disposition == local_publication_disposition::untouched,
          "pre-effect abort changed destination state");
    } catch (...) {
        failed.observe(std::current_exception());
    }
    take(co_await drive.lifecycle(replace.close()));
    take(failed.outcome());
    co_await check_contents(files, path, drive, 'b');

    // A dependency the rename waits for: once the temporary is durable it is
    // awaited, and when it fails the temporary is removed, the target keeps
    // its record and the publisher fences.
    {
        seastar::abort_source gate_abort;
        codec::cooperative_work gate_work{
          codec::limits::defaults(), gate_abort};
        local_file_publisher<Files> gated{
          files,
          budget,
          {owner(),
           root,
           root,
           name,
           runtime::file_rename_policy::replace,
           generation(2)}};
        runtime::first_failure gate_failed;
        try {
            bool awaited = false;
            auto refused = co_await drive.lifecycle(gated.publish(
              {owner(), generation(3), generation(2)},
              payload('d'),
              gate_work,
              [&awaited] {
                  awaited = true;
                  return seastar::make_ready_future<runtime::result<void>>(
                    runtime::failure(
                      runtime::operation_error{
                        errc::io_failure, runtime::operation_kind::file}));
              }));
            require(
              awaited && refused.failure.error()
                && refused.failure.error()->code() == errc::io_failure
                && refused.stage == local_publication_stage::file_closed
                && refused.disposition
                     == local_publication_disposition::untouched
                && gated.fenced(),
              "a failed rename dependency published or kept the publisher");
            const auto temporary = take(local_child_path(
              root, take(local_temporary_name(name, generation(3), 0))));
            require(
              !take(co_await drive.lifecycle(files.exists(temporary))),
              "a failed rename dependency left its temporary");
        } catch (...) {
            gate_failed.observe(std::current_exception());
        }
        take(co_await drive.lifecycle(gated.close()));
        take(gate_failed.outcome());
    }
    co_await check_contents(files, path, drive, 'b');
    require(
      budget.snapshot().tasks == 0 && budget.snapshot().handles == 0
        && budget.snapshot().bytes == 0,
      "publication leaked admission");
}

// What a measured writer makes of an append that failed.
enum class after_failure : std::uint8_t { returns_it, deaf, its_own, throws };
// Writes `pages` of 4 KiB, each of one letter.
struct measured_pages final {
    unsigned pages;
    after_failure then{after_failure::returns_it};
    seastar::future<runtime::result<void>>
    operator()(local_publication_stream& stream, codec::cooperative_work&) {
        for (unsigned page = 0; page != pages; ++page) {
            const auto before = stream.written();
            auto done = co_await stream.append(
              payload(static_cast<char>('a' + page)));
            if (done) continue;
            require(
              stream.written() == before, "a refused append counted its bytes");
            auto after = co_await stream.append(payload('z'));
            require(
              !after && after.error().code() == errc::closed,
              "a stream went on after a failed append");
            switch (then) {
            case after_failure::returns_it:
                co_return runtime::failure(done.error());
            case after_failure::deaf:
                co_return runtime::result<void>{};
            case after_failure::its_own:
                co_return runtime::failure(detail::path_error(errc::aborted));
            case after_failure::throws:
                throw std::runtime_error("a measured writer gave up");
            }
        }
        co_return runtime::result<void>{};
    }
};
// How a writer can lose a page without saying so.
enum class page_lost : std::uint8_t {
    // It begins a second append before the first ended, and minds neither.
    overlapped,
    // It returns while one is still on its way.
    running,
    // It swallows the failure of the append's own allocation.
    unallocated,
    // It throws, though every append succeeded.
    abandoned
};
struct careless_pages final {
    page_lost how;
    seastar::future<runtime::result<void>>
    operator()(local_publication_stream& stream, codec::cooperative_work&) {
        take(co_await stream.append(payload('a')));
        if (how == page_lost::abandoned)
            throw std::runtime_error("a measured writer gave up");
        if (how == page_lost::overlapped) {
            auto first = stream.append(payload('b'));
            require(!first.available(), "an append ended before it was waited");
            static_cast<void>(co_await stream.append(payload('c')));
            static_cast<void>(co_await std::move(first));
        }
        if (how == page_lost::running) {
            auto left = stream.append(payload('b'));
            require(!left.available(), "an append ended before it was waited");
            static_cast<void>(std::move(left));
        }
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        if (how == page_lost::unallocated) {
            auto page = payload('b');
            auto& injector = seastar::memory::local_failure_injector();
            std::optional<seastar::future<runtime::result<void>>> lost;
            injector.fail_after(0);
            try {
                lost.emplace(stream.append(std::move(page)));
            } catch (const std::bad_alloc&) {
            }
            const bool injected = injector.failed();
            injector.cancel();
            require(injected, "an append allocated nothing");
            try {
                if (lost) static_cast<void>(co_await std::move(*lost));
            } catch (const std::bad_alloc&) {
            }
        }
#endif
        co_return runtime::result<void>{};
    }
};

template<runtime::file_system_backend Files>
local_file_publisher<Files> measured_publisher(
  Files& files,
  workload_budget& budget,
  const runtime::file_path& root,
  std::string_view name) {
    return local_file_publisher<Files>{
      files,
      budget,
      {owner(),
       root,
       root,
       take(runtime::file_name::make(std::string{name})),
       runtime::file_rename_policy::no_replace,
       {}}};
}

template<runtime::file_system_backend Files, typename Driver>
seastar::future<> careless_writers(
  Files& files,
  runtime::file_path root,
  workload_budget& budget,
  Driver drive) {
    for (const auto how :
         {page_lost::overlapped,
          page_lost::running,
          page_lost::unallocated,
          page_lost::abandoned}) {
#if !defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
        if (how == page_lost::unallocated) continue;
#endif
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        auto publisher = measured_publisher(
          files, budget, root, "measured-careless");
        auto made = co_await drive.lifecycle(publisher.publish_stream(
          {owner(), generation(1), {}},
          careless_pages{how},
          byte_count{64_KiB},
          byte_count{64_KiB},
          work));
        take(co_await drive.lifecycle(publisher.close()));
        require(
          (how == page_lost::abandoned
             ? made.failure.exception() != nullptr
             : made.failure.error()
                 && made.failure.error()->code() == errc::closed)
            && made.disposition == local_publication_disposition::untouched,
          "a file was published without a page its writer lost");
    }
}

#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
// Every allocation of the publication's own admission fails once, and the next
// attempt finds nothing of the last.
template<runtime::file_system_backend Files, typename Driver>
seastar::future<> measured_admission(
  Files& files,
  runtime::file_path root,
  workload_budget& budget,
  Driver drive) {
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto& injector = seastar::memory::local_failure_injector();
    bool completed = false;
    unsigned failures = 0;
    for (unsigned allocation = 0; allocation != 128 && !completed;
         ++allocation) {
        auto publisher = measured_publisher(
          files, budget, root, "measured-" + std::to_string(allocation));
        const local_publication_request request{owner(), generation(1), {}};
        std::optional<seastar::future<local_publication_outcome>> pending;
        std::exception_ptr exception;
        injector.fail_after(allocation);
        try {
            pending.emplace(publisher.publish_stream(
              request,
              measured_pages{2},
              byte_count{64_KiB},
              byte_count{64_KiB},
              work));
        } catch (...) {
            exception = std::current_exception();
        }
        const bool injected = injector.failed();
        injector.cancel();
        bool durable = false;
        if (pending) {
            try {
                auto made = co_await drive.lifecycle(std::move(*pending));
                durable = made.disposition
                          == local_publication_disposition::durable;
                require(
                  injected || !made.failure.failed(),
                  "an unfaulted publication failed");
            } catch (...) {
                exception = std::current_exception();
            }
        }
        take(co_await drive.lifecycle(publisher.close()));
        if (exception) {
            require(injected, "an unrelated exception");
            try {
                std::rethrow_exception(exception);
            } catch (const std::bad_alloc&) {
            }
        }
        require(
          budget.snapshot().tasks == 0 && budget.snapshot().bytes == 0,
          "a failed admission kept its grant");
        failures += injected;
        completed = !injected && durable;
    }
    require(
      completed && failures != 0, "the admission sweep did not reach its end");
}
#endif

// A stream whose writer says how long the file became.
template<runtime::file_system_backend Files, typename Driver>
seastar::future<> measured_streams(
  Files& files,
  workload_budget& budget,
  runtime::file_path root,
  Driver drive) {
    struct trial final {
        std::string_view name;
        measured_pages writer;
        std::uint64_t most;
        std::optional<errc> refused;
    };
    const std::array trials{
      trial{"measured-short", {3}, 64_KiB, std::nullopt},
      trial{"measured-full", {4}, 16_KiB, std::nullopt},
      trial{"measured-past", {4}, 16_KiB - 1, errc::out_of_range},
      trial{"measured-none", {0}, 64_KiB, errc::invalid_argument},
      trial{
        "measured-deaf",
        {4, after_failure::deaf},
        16_KiB - 1,
        errc::out_of_range},
      trial{
        "measured-own",
        {4, after_failure::its_own},
        16_KiB - 1,
        errc::out_of_range},
      trial{
        "measured-thrown",
        {4, after_failure::throws},
        16_KiB - 1,
        errc::out_of_range}};
    for (const auto& input : trials) {
        const auto name = take(
          runtime::file_name::make(std::string{input.name}));
        const auto path = take(local_child_path(root, name));
        seastar::abort_source abort;
        codec::cooperative_work work{codec::limits::defaults(), abort};
        local_file_publisher<Files> publisher{
          files,
          budget,
          {owner(),
           root,
           root,
           name,
           runtime::file_rename_policy::no_replace,
           {}}};
        runtime::first_failure failed;
        try {
            auto made = co_await drive.lifecycle(publisher.publish_stream(
              {owner(), generation(1), {}},
              measured_pages{input.writer},
              byte_count{input.most},
              byte_count{64_KiB},
              work));
            const auto visible = take(
              co_await drive.lifecycle(files.exists(path)));
            const auto temporary = take(local_child_path(
              root, take(local_temporary_name(name, generation(1), 0))));
            require(
              !take(co_await drive.lifecycle(files.exists(temporary))),
              "a measured stream left its temporary");
            if (input.refused) {
                require(
                  made.failure.error()
                    && made.failure.error()->code() == *input.refused
                    && made.disposition
                         == local_publication_disposition::untouched
                    && !visible,
                  "a measured stream of another length was published");
            } else {
                take(made.failure.outcome());
                require(
                  made.disposition == local_publication_disposition::durable
                    && visible,
                  "a measured stream was not published");
                auto file = take(
                  co_await drive.lifecycle(files.open(path, {})));
                runtime::first_failure read;
                try {
                    require(
                      take(co_await drive.lifecycle(file.size()))
                        == input.writer.pages * std::uint64_t{4_KiB},
                      "a measured stream has another length than its writer's");
                } catch (...) {
                    read.observe(std::current_exception());
                }
                read.observe(co_await drive.lifecycle(file.close()));
                take(read.outcome());
            }
        } catch (...) {
            failed.observe(std::current_exception());
        }
        take(co_await drive.lifecycle(publisher.close()));
        take(failed.outcome());
    }
    co_await careless_writers(files, root, budget, drive);
#if defined(SEASTAR_ENABLE_ALLOC_FAILURE_INJECTION)
    co_await measured_admission(files, root, budget, drive);
#endif
    require(
      budget.snapshot().tasks == 0 && budget.snapshot().handles == 0
        && budget.snapshot().bytes == 0,
      "a measured stream leaked admission");
}

template<runtime::file_system_backend Files, typename Driver>
seastar::future<> walk(Files& files, runtime::file_path root, Driver drive) {
    auto paths = take(local_paths::make(root));
    const std::array<std::uint64_t, 3> numbers{1, 257, 0xab};
    std::set<std::string> expected, observed;
    for (auto n : numbers) {
        auto id = local_wal_high{}.checked_advance(n)->incarnation().value();
        auto path = take(paths.wal(0, id));
        auto slash = path.value().rfind('/');
        take(
          co_await drive.lifecycle(files.create_directories(
            take(runtime::file_path::make(path.value().substr(0, slash))))));
        auto file = take(
          co_await drive.lifecycle(files.open(
            path,
            {.access = runtime::file_access::read_write,
             .create = true,
             .exclusive = true})));
        take(co_await drive.lifecycle(file.close()));
        expected.insert(path.value());
    }
    seastar::abort_source abort;
    codec::cooperative_work work{codec::limits::defaults(), abort};
    auto visitor = [&observed](const runtime::file_path& path) {
        require(
          observed.insert(path.value()).second, "walker repeated an entry");
        return seastar::make_ready_future<runtime::result<bool>>(true);
    };
    take(
      co_await drive.lifecycle(walk_local_buckets(
        files,
        paths.root(),
        take(paths.buckets(0, local_bucket_kind::wal)),
        local_bucket_kind::wal,
        work,
        visitor)));
    require(
      observed == expected,
      "walker lost canonical names or inferred contiguous IDs");
    auto unknown = take(local_child_path(
      take(paths.buckets(0, local_bucket_kind::wal)),
      take(runtime::file_name::make("unexpected"))));
    take(co_await drive.lifecycle(files.create_directories(unknown)));
    observed.clear();
    auto rejected = co_await drive.lifecycle(walk_local_buckets(
      files,
      paths.root(),
      take(paths.buckets(0, local_bucket_kind::wal)),
      local_bucket_kind::wal,
      work,
      visitor));
    require(
      !rejected && rejected.error().code() == errc::unsupported_format,
      "unknown bucket silently ignored");
    require(
      take(co_await drive.lifecycle(files.exists(unknown))),
      "unknown bucket was removed");
}
} // namespace publication_contract
} // namespace kwaque::storage::testing
