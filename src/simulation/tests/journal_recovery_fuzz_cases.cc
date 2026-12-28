#include "src/simulation/tests/journal_recovery_fuzz_cases.h"

#include "src/base/units.h"
#include "src/codec/tests/envelope_decode_test_support.h"
#include "src/raft/journal_files.h"
#include "src/raft/journal_recovery.h"
#include "src/raft/tests/journal_contract.h"
#include "src/raft/tests/journal_harness.h"
#include "src/runtime/testing/fuzz_verdict.h"
#include "src/simulation/scheduler_driver.h"
#include "src/simulation/tests/journal_simulation.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <map>
#include <new>
#include <optional>
#include <utility>
#include <variant>

namespace kwaque::simulation::testing {
namespace {
using namespace kwaque::raft;
using namespace kwaque::raft::testing;
using namespace kwaque::raft::testing::journal_simulation;
constexpr std::uint32_t file_count = 4;

journal_options bare() {
    return {.free_files = file_count - 1, .existing = true};
}

// A journal of three files in use and one that is free, and what its groups
// were after every write: one rests on entries of the oldest file, one goes on
// with snapshots and overwrites, one has a few entries in the first file and
// the last, and one left.
// The last write is one that nothing vouches for: a journal that is served
// without it lost nothing.
struct group_seen final {
    std::uint64_t first, last;
    entry_chain chain;
    std::optional<hard_state> state;
    std::optional<durable_snapshot> snapshot;
    bool operator==(const group_seen&) const = default;
};
struct journal_image final {
    std::vector<std::string> files;
    // Everything each group ever was.
    std::map<group_id, std::vector<group_seen>> known;
    // The ends that a later write vouches for.
    std::map<group_id, std::uint64_t> certain;
    // Of each file, the sectors that every start needs.
    std::vector<std::vector<bool>> vital;
};
template<std::size_t Count>
std::vector<std::vector<bool>> needed_sectors(
  fake_shard& shard,
  const std::array<twin*, Count>& groups,
  const std::map<group_id, std::uint64_t>& certain) {
    struct place final {
        std::uint32_t file;
        std::uint64_t begin, end;
    };
    std::vector<std::vector<bool>> needed(
      file_count, std::vector<bool>(1_MiB / 512));
    const auto mark = [&needed](const place& of) {
        for (auto at = of.begin / 512; at * 512 < of.end; ++at)
            needed[of.file][at] = true;
    };
    // Of every entry, the last record that held it.
    std::map<std::pair<std::uint32_t, std::uint64_t>, place> holders;
    for (std::uint32_t file = 0; file != 3; ++file) {
        const auto writes = shard.scan(file);
        for (const auto& write : writes)
            for (const auto& record : write) {
                const place at{
                  file,
                  record.position,
                  record.position + record.bytes.value()};
                if (file == 2 && &write != &writes.back()) mark(at);
                const auto* held = std::get_if<journal_entries>(&record.value);
                if (!held) continue;
                const auto group = held->group().number;
                for (auto index = held->first_index().value();
                     index <= held->last_index().value();
                     ++index)
                    holders.insert_or_assign(std::pair{group, index}, at);
            }
    }
    for (std::uint32_t group = 0; group != Count; ++group)
        for (auto index = groups[group]->model.first();
             index <= certain.at(vnode(group));
             ++index)
            mark(holders.at({group, index}));
    return needed;
}
journal_image made_image() {
    journal_image image;
    simulate([&image](const simulated& with) {
        auto shard = with.journal(
          short_files(file_count), {.free_files = file_count - 1});
        twin rests{*shard, 0}, goes_on{*shard, 1}, again{*shard, 2};
        const std::array all{&rests, &goes_on, &again};
        const auto note = [&] {
            for (const auto* one : all) {
                const auto& is = one->model;
                auto& known = image.known[one->group->id()];
                group_seen now{
                  is.first(),
                  is.last(),
                  is.chain(is.last()),
                  is.state(),
                  is.durable()};
                if (known.empty() || known.back() != now)
                    known.push_back(std::move(now));
            }
        };
        const auto ends = [&] {
            for (const auto* one : all)
                image.certain[one->group->id()] = one->model.last();
        };
        for (auto* one : all) {
            one->reading(false);
            one->create(4, {configured(1, voters({7})), command(1, 2)});
            note();
        }
        const auto left = shard->create(3);
        staged_batch gone;
        gone.batch.clean(left);
        must(shard->write(gone));
        rests.append_in(3, {1, 1, 1});
        note();
        again.append_in(3, {1, 2});
        note();
        while (shard->log->files_in_use() != 3) {
            const auto at = goes_on.model.last() + 1;
            goes_on.append(at, {command(3, at, 50'000), command(3, at + 100)});
            note();
            if (at % 5 == 0) {
                goes_on.append(at + 1, {command(3, at + 200)});
                note();
            }
            if (at % 9 == 0) {
                goes_on.snapshot(at - 1);
                note();
            }
        }
        rests.append_in(6, {2, 2});
        note();
        again.append_in(5, {2});
        note();
        auto voted = *again.model.state();
        voted.term = log_term{voted.term.value() + 1};
        voted.vote = voter(9);
        again.put(voted);
        note();
        ends();
        // A quiet second's footer.
        pass(with, std::chrono::seconds{2});
        goes_on.append_in(goes_on.model.last() + 1, {3});
        note();
        cut_off(*shard);
        for (std::uint32_t file = 0; file != file_count; ++file)
            image.files.push_back(shard->bytes(file, 0, 1_MiB));
        image.vital = needed_sectors(*shard, all, image.certain);
    }).get();
    return image;
}
const journal_image& image() {
    static const journal_image made = made_image();
    return made;
}

// Where the record that holds `at` begins and ends, by what each says of its
// length. Nothing where there is none.
std::optional<std::pair<std::size_t, std::size_t>>
record_at(std::string_view bytes, std::size_t at) {
    for (std::size_t record = 0; record + 112 <= bytes.size();) {
        if (bytes.substr(record, 4) != "KQBF") {
            record = (record / unit + 1) * unit;
            if (record > at) break;
            continue;
        }
        std::uint32_t body = 0;
        for (std::size_t i = 4; i-- != 0;)
            body = (body << 8U)
                   | static_cast<unsigned char>(bytes[record + 12 + i]);
        const auto next = record + 32 + body;
        if (next > bytes.size()) break;
        if (at < next) return std::pair{record, next};
        record = next;
    }
    return std::nullopt;
}

// A file that is removed is empty.
void apply(std::vector<std::string>& files, const journal_edit_control& of) {
    auto& bytes = files[of.file % file_count];
    const auto kind = static_cast<journal_edit>(of.edit % journal_edit_count);
    if (bytes.empty() || kind == journal_edit::none) return;
    const auto was = bytes;
    const auto place = [&](std::uint8_t low, std::uint8_t high) {
        return (std::size_t{low} | (std::size_t{high} << 8U)) * 64
               % bytes.size();
    };
    const auto at = place(of.low, of.high);
    const auto run = std::min<std::size_t>(
      std::size_t{of.length} * 16 + 1, bytes.size() - at);
    const auto sector = at / 512 * 512;
    switch (kind) {
    case journal_edit::none:
        break;
    case journal_edit::flip: {
        const auto byte = std::min(at + of.length % 64, bytes.size() - 1);
        bytes[byte] ^= static_cast<char>(1U << (of.value % 8U));
        break;
    }
    case journal_edit::zeros:
        std::fill_n(bytes.begin() + static_cast<std::ptrdiff_t>(at), run, '\0');
        break;
    case journal_edit::junk:
        for (std::size_t i = 0; i != run; ++i)
            bytes[at + i] = static_cast<char>(of.value + 31 * i);
        break;
    case journal_edit::torn:
        bytes.replace(sector, 512, 512, '\0');
        break;
    case journal_edit::foreign: {
        const auto& from = files[(of.file + 1U + of.value) % file_count];
        if (from.size() < sector + 512) break;
        bytes.replace(sector, 512, from.substr(sector, 512));
        break;
    }
    case journal_edit::moved: {
        const auto from = place(of.other_low, of.other_high) / unit * unit;
        const auto length = std::min<std::size_t>(
          (std::size_t{of.length % 32U} + 1) * unit,
          bytes.size() - std::max(from, at / unit * unit));
        bytes.replace(at / unit * unit, length, was.substr(from, length));
        break;
    }
    case journal_edit::forged: {
        const auto record = record_at(bytes, at);
        if (!record) break;
        const auto [begin, end] = *record;
        auto one = bytes.substr(begin, end - begin);
        const auto field
          = 32 + (of.length % std::min<std::size_t>(one.size() - 32, 256));
        one[field] = static_cast<char>(of.value);
        namespace envelope = codec::testing::envelope_fixture;
        envelope::put_u32(
          one, 24, envelope::crc32c(std::string_view{one}.substr(32)));
        envelope::repair_header_crc(one);
        bytes.replace(begin, one.size(), one);
        break;
    }
    case journal_edit::cut:
        bytes.resize(at / unit * unit);
        break;
    case journal_edit::removed:
        bytes.clear();
        break;
    }
}
// The sectors of a file that differ, up to the second block with one; two of a
// file whose size does.
std::vector<std::size_t>
sectors_changed(std::string_view was, std::string_view now) {
    if (was.size() != now.size()) return {0, unit / 512};
    std::vector<std::size_t> found;
    for (std::size_t at = 0; at != was.size(); at += 512) {
        if (was.substr(at, 512) == now.substr(at, 512)) continue;
        found.push_back(at / 512);
        if (found.front() * 512 / unit != at / unit) break;
    }
    return found;
}
} // namespace

std::string_view
journal_recovery_verdict(const journal_recovery_seen& seen) noexcept {
    if (
      seen.changed == 0
      && (!seen.sound || seen.invented || seen.shorter || !seen.went_on))
        return "baseline";
    if (seen.wrote) return "wrote";
    if (!seen.sound)
        return seen.changed == 1 && !seen.wide && !seen.forged && !seen.vital
                 ? std::string_view{"refused"}
                 : std::string_view{};
    if (seen.invented && !seen.forged) return "invented";
    if (seen.shorter && seen.changed == 1 && !seen.wide && !seen.forged)
        return "dropped";
    if (!seen.went_on) return "stuck";
    return {};
}

journal_recovery_result
exercise_journal_recovery(std::span<const journal_edit_control> edits) {
    journal_recovery_result result;
    auto& seen = result.seen;
    auto files = image().files;
    for (const auto& edit : edits) {
        const auto was = files[edit.file % file_count];
        apply(files, edit);
        const auto sectors = sectors_changed(
          was, files[edit.file % file_count]);
        if (sectors.empty()) continue;
        ++seen.changed;
        seen.wide = seen.wide
                    || sectors.front() * 512 / unit
                         != sectors.back() * 512 / unit;
        seen.vital = seen.vital
                     || std::ranges::any_of(sectors, [&](std::size_t at) {
                            return image().vital[edit.file % file_count][at];
                        });
        seen.forged = seen.forged
                      || edit.edit % journal_edit_count
                           == static_cast<std::uint8_t>(journal_edit::forged);
    }
    try {
        simulate([&](const simulated& with) {
            auto shard = with.journal(short_files(file_count), bare());
            for (std::uint32_t file = 0; file != file_count; ++file)
                if (!files[file].empty()) shard->lay(file, files[file]);
            using logs = std::map<group_id, group_seen>;
            const auto read = [&]() -> std::optional<logs> {
                const auto before = device_changes(with.files);
                auto found = shard->read();
                seen.wrote = seen.wrote || device_changes(with.files) != before;
                if (!found) return std::nullopt;
                std::optional<logs> held;
                if ((*found)->report().verdict == journal_verdict::sound) {
                    held.emplace();
                    for (const auto& [id, log] : (*found)->state().groups)
                        held->emplace(
                          id,
                          group_seen{
                            log->first_index().value(),
                            log->last_index().value(),
                            log->last_chain(),
                            log->state(),
                            log->snapshot()});
                }
                shard->done((*found)->close());
                return held;
            };
            const auto first = read();
            if (!first) return;
            seen.sound = true;
            for (const auto& [id, is] : *first) {
                const auto known = image().known.find(id);
                seen.invented = seen.invented || known == image().known.end()
                                || !std::ranges::contains(known->second, is);
            }
            for (const auto& [id, last] : image().certain) {
                const auto is = first->find(id);
                seen.shorter = seen.shorter || is == first->end()
                               || is->second.last < last;
            }
            shard->open();
            must(shard->close());
            shard->log.reset();
            seen.went_on = read() == first;
        }).get();
    } catch (const std::bad_alloc&) {
        result.word = "exhausted";
        return result;
    } catch (const scheduler_liveness_error& failure) {
        result.word = "hang";
        result.about = failure.what();
        return result;
    } catch (const std::exception& thrown) {
        result.word = "threw";
        result.about = thrown.what();
        return result;
    }
    result.word = journal_recovery_verdict(seen);
    return result;
}

std::vector<journal_edit_control>
journal_edits_of(std::span<const std::uint8_t> input) {
    std::vector<journal_edit_control> edits;
    for (; input.size() >= 8; input = input.subspan(8))
        edits.push_back(
          {input[0],
           input[1],
           input[2],
           input[3],
           input[4],
           input[5],
           input[6],
           input[7]});
    return edits;
}

void fuzz_journal_recovery(std::span<const std::uint8_t> input) {
    const auto result = exercise_journal_recovery(journal_edits_of(input));
    if (!result.word.empty())
        runtime::testing::fail_fuzz_verdict(
          result.word,
          "a journal with " + std::to_string(input.size() / 8)
            + " edits: " + result.about);
}

} // namespace kwaque::simulation::testing
