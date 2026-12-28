#include "src/simulation/tests/journal_trace.h"

#include "src/raft/journal_files.h"
#include "src/raft/journal_format.h"
#include "src/simulation/fake_file_test_support.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <span>
#include <stdexcept>
#include <string_view>

namespace kwaque::raft::testing::journal_simulation {
namespace {
constexpr std::uint64_t sector = 512;

std::string number(std::uint64_t value) { return std::to_string(value); }
std::string field(std::string_view name, std::uint64_t value) {
    return ", " + std::string{name} + " |-> " + number(value);
}
std::string field(std::string_view name, const std::string& value) {
    return ", " + std::string{name} + " |-> " + value;
}
std::string text_of(std::string_view text) {
    return '"' + std::string{text} + '"';
}
std::string step(std::string_view name, const std::string& fields = {}) {
    return "[is |-> " + text_of(name) + fields + "]";
}
template<typename Items, typename Each>
std::string listed(const Items& items, Each each) {
    std::string text;
    for (const auto& item : items)
        text += (text.empty() ? "" : ", ") + each(item);
    return "<<" + text + ">>";
}
bool zeros(std::string_view data) {
    return data.find_first_not_of('\0') == std::string_view::npos;
}
std::uint32_t group_of(group_id id) { return id.number + 1; }
} // namespace

journal_trace::journal_trace(const simulated& with, fake_shard& shard)
  : with_(with)
  , shard_(shard) {
    for (std::uint32_t file = 0; file != shard.config.files; ++file) {
        files_.emplace(with.object_of(shard.path(file)).value(), file);
        durable_.push_back(visible(file));
        // A file that begins with zeros is no file of the journal's yet.
        const auto head = durable_.back().substr(0, unit);
        incarnations_.push_back(
          zeros(head)
            ? std::nullopt
            : std::optional{
                shard.decoded(bytes_of(head), 0, std::nullopt).front().use});
    }
    fake_file_test_access::observe_steps(
      with.files, [this](const simulation::fake_device_step& seen) noexcept {
          using kind = simulation::fake_device_step::kind;
          const auto file = files_.find(seen.file.value());
          if (file == files_.end() || aside_) return;
          switch (seen.what) {
          case kind::write_asked:
              events_.emplace_back(
                write_asked{
                  file->second,
                  seen.position,
                  {seen.data.data(), seen.data.size()}});
              break;
          case kind::write_ended:
              events_.emplace_back(
                write_ended{file->second, seen.position, seen.written});
              break;
          case kind::flush_ended:
              events_.emplace_back(flush_ended{file->second});
              break;
          }
      });
}
journal_trace::~journal_trace() {
    fake_file_test_access::observe_steps(with_.files, {});
}

std::string journal_trace::visible(std::uint32_t file) const {
    return with_.visible(shard_.path(file));
}

std::uint32_t
journal_trace::accepted(const char* kind, std::vector<entry> entries) noexcept {
    const auto batch = ++batches_;
    auto line = step(
      "accept",
      field("k", text_of(kind))
        + field("e", listed(entries, [](const entry& of) {
                    return "[g |-> " + number(of.group) + ", i |-> "
                           + number(of.index) + ", t |-> " + number(of.term)
                           + "]";
                })));
    events_.emplace_back(
      batch_accepted{batch, std::move(line), std::move(entries), false});
    return batch;
}
std::uint32_t
journal_trace::marked(std::uint32_t group, std::uint64_t index) noexcept {
    const auto batch = ++batches_;
    events_.emplace_back(
      batch_accepted{
        batch,
        step("taken", field("g", group) + field("at", index)),
        {{group, index, 0}},
        true});
    return batch;
}
void journal_trace::reads(std::uint32_t group) noexcept {
    events_.emplace_back(told{step("reads", field("g", group))});
}
std::uint32_t journal_trace::carried(entry last) noexcept {
    const auto batch = ++batches_;
    events_.emplace_back(
      batch_accepted{
        batch, step("carry", field("g", last.group)), {last}, false});
    return batch;
}
void journal_trace::dropped(std::uint32_t group) noexcept {
    events_.emplace_back(told{step("dropped", field("g", group))});
}
void journal_trace::answered(std::uint32_t batch) noexcept {
    events_.emplace_back(batch_answered{batch});
}

void journal_trace::follow() {
    while (!events_.empty()) {
        const auto one = std::move(events_.front());
        events_.pop_front();
        std::visit([this](const auto& what) { on(what); }, one);
    }
}

void journal_trace::tell_accepted(std::size_t count) {
    for (; count != 0; --count) {
        say(std::move(waiting_.front().line));
        waiting_.pop_front();
    }
}
void journal_trace::on(const batch_accepted& of) {
    for (const auto& one : of.entries)
        if (of.snapshot)
            of_snapshot_.insert_or_assign({one.group, one.index}, of.batch);
        else
            of_entry_.insert_or_assign(
              {one.group, one.index, one.term}, of.batch);
    waiting_.push_back(of);
}
void journal_trace::on(const told& of) {
    tell_accepted(waiting_.size());
    say(of.line);
}
void journal_trace::on(const batch_answered& of) {
    tell_accepted(waiting_.size());
    say(step("answered", field("v", of.batch)));
}

std::uint32_t
journal_trace::batch_at(std::uint32_t group, entry_chain chain) const {
    return chain == empty_chain ? 0 : chains_.at({group, chain.bytes()});
}

// The step that a write of records is, by its first one.
std::string journal_trace::records_of(const write_asked& of) {
    const auto file = field("f", of.file + 1);
    const auto at = field("b", of.position / unit);
    const auto records = shard_.decoded(
      bytes_of(of.data),
      of.position,
      of.position == 0 ? std::nullopt : incarnations_[of.file]);
    const auto& first = records.front();
    incarnations_[of.file] = first.use;
    if (std::holds_alternative<journal_seal>(first.value)) {
        if (of.position == 0) {
            say(step("zeros", field("w", text_of("name")) + file));
            return "name";
        }
        // A start's is a step of its own; the other goes out with the end of
        // the first write of the file it names.
        say(step(starting_ ? "seal" : "sealing", file + at));
        return "seal";
    }
    if (const auto* footer = std::get_if<journal_footer>(&first.value)) {
        say(step(
          "footer",
          file + at + field("no", footer->start_number)
            + field("end", first.stamps.certified_end.value() / unit)));
        return "footer";
    }
    if (const auto* header = std::get_if<journal_file_header>(&first.value)) {
        // The batch that did not fit the file before it, if it is not told.
        tell_accepted(std::min<std::size_t>(waiting_.size(), 1));
        std::array<std::string, groups> summaries;
        summaries.fill("<<1, 0, 0, 0, 1>>");
        for (const auto& record : records)
            if (const auto* of = std::get_if<group_summary>(&record.value))
                summaries.at(group_of(of->group) - 1) = listed(
                  std::array<std::uint64_t, 5>{
                    of->first_index.value(),
                    batch_at(group_of(of->group), of->prior_chain),
                    of->last_index.value(),
                    batch_at(group_of(of->group), of->last_chain),
                    std::max(std::uint64_t{1}, of->last_term.value())},
                  number);
        say(step(
          "first",
          file + field("q", header->sequence)
            + field("end", header->predecessor->sealed_end.value() / unit)
            + field("no", header->start_number)
            + field(
              "m", listed(summaries, [](const auto& text) { return text; }))));
        ++files_begun_;
        return "first";
    }
    std::vector<std::uint32_t> batches;
    for (const auto& record : records) {
        std::optional<std::uint32_t> batch;
        if (const auto* held = std::get_if<journal_entries>(&record.value))
            batch = of_entry_.at(
              {group_of(held->group()),
               held->last_index().value(),
               held->entries().back().head.term.value()});
        else if (
          const auto* marker = std::get_if<snapshot_marker>(&record.value))
            batch = of_snapshot_.at(
              {group_of(marker->group), marker->snapshot.last_index.value()});
        if (!batch) continue;
        // Its own block, or the first ones of a write that is all its own.
        if (record.position / unit != of.position / unit + batches.size())
            throw std::logic_error("a traced run writes a record a block");
        batches.push_back(*batch);
    }
    written_ = batches.back();
    // Those accepted before it was made ready are the ones it takes.
    std::size_t taken = 0;
    while (taken != waiting_.size() && waiting_[taken].batch <= batches.back())
        ++taken;
    tell_accepted(taken);
    say(step(
      "cohort",
      file + at + field("s", first.stamps.certified_end.value() / unit)
        + field(
          "v", listed(batches, [](auto batch) { return number(batch); }))));
    return "cohort";
}

void journal_trace::on(const write_asked& of) {
    open_write made{of.file, of.position, of.data, {}};
    if (!zeros(of.data)) {
        made.name = records_of(of);
    } else if (!starting_) {
        const bool front = of.position == 0;
        if (front || of.position == unit)
            say(step(
              "zeros",
              field("w", text_of(front ? "front" : "body"))
                + field("f", of.file + 1)));
        if (front)
            made.name = "front";
        else if (
          of.position + of.data.size() == shard_.config.file_bytes.value())
            made.name = "body";
    }
    open_.push_back(std::move(made));
}
void journal_trace::on(const write_ended& of) {
    const auto at = std::ranges::find_if(open_, [&of](const auto& one) {
        return !one.ended && one.file == of.file && one.position == of.position;
    });
    if (at == open_.end() || at->data.size() != of.bytes)
        throw std::logic_error("a write ended that was not asked for whole");
    // Only a start writes through a handle that asks for nothing durable.
    if (starting_ && zeros(at->data)) {
        at->ended = true;
        return;
    }
    if (!starting_ && zeros(at->data) && at->name != "front") {
        // A body ends with the last of its parts.
        at->ended = true;
        const auto part = [&of](const auto& one) {
            return one.file == of.file && one.name != "front";
        };
        const bool whole = std::ranges::any_of(
                             open_,
                             [&](const auto& one) {
                                 return part(one) && one.name == "body";
                             })
                           && std::ranges::all_of(open_, [&](const auto& one) {
                                  return !part(one) || one.ended;
                              });
        if (!whole) return;
        std::erase_if(open_, [&](const auto& one) {
            if (!part(one)) return false;
            durable_[one.file].replace(one.position, one.data.size(), one.data);
            return true;
        });
        tell_accepted(waiting_.size());
        say(step(
          "ended",
          field("w", text_of("body")) + field("f", of.file + 1)
            + field("b", 1)));
        return;
    }
    durable_[of.file].replace(of.position, of.bytes, at->data);
    if (!at->name.empty()) {
        tell_accepted(waiting_.size());

        say(step(
          "ended",
          field("w", text_of(at->name)) + field("f", of.file + 1)
            + field("b", of.position / unit)));
    }
    open_.erase(at);
}
void journal_trace::on(const flush_ended& of) {
    std::erase_if(open_, [this, &of](const auto& one) {
        if (!one.ended || one.file != of.file) return false;
        durable_[one.file].replace(one.position, one.data.size(), one.data);
        return true;
    });
    auto fields = field("f", of.file + 1);
    // The head's says what a start leaves behind its content.
    if (head_ && head_->first == of.file) {
        const auto rest = std::string_view{durable_[of.file]}.substr(
          head_->second,
          shard_.config.file_bytes.value() - 3 * unit - head_->second);
        fields += field("clean", zeros(rest) ? "TRUE" : "FALSE");
        head_.reset();
    }
    say(step("flush", fields));
}

void journal_trace::stopped() {
    follow();
    tell_accepted(waiting_.size());
    if (!open_.empty()) throw std::logic_error("a stop left a write open");
    say(step("stop"));
    starting_ = true;
}
void journal_trace::lost_power() {
    follow();
    tell_accepted(waiting_.size());
    std::vector<std::string> fates;
    cut_short_.clear();
    std::vector<std::string> now;
    for (std::uint32_t file = 0; file != shard_.config.files; ++file)
        now.push_back(visible(file));
    for (const auto& one : open_)
        for (std::uint64_t from = 0; from != one.data.size(); from += unit) {
            const auto at = one.position + from;
            const auto wanted = std::string_view{one.data}.substr(from, unit);
            const auto was = std::string_view{durable_[one.file]}.substr(
              at, unit);
            const auto is = std::string_view{now[one.file]}.substr(at, unit);
            if (wanted == was || is == was) continue;
            if (is != wanted) cut_short_.emplace(one.file, at / unit);
            const char* as = "garbled";
            if (is == wanted) {
                as = "kept";
            } else {
                // Cut short, it has a sector as it was where another is to be.
                for (std::uint64_t part = 0; part != unit; part += sector)
                    if (
                      wanted.substr(part, sector) != was.substr(part, sector)
                      && is.substr(part, sector) == was.substr(part, sector))
                        as = "short";
            }
            fates.push_back(
              "[f |-> " + number(one.file + 1) + ", b |-> " + number(at / unit)
              + ", as |-> " + text_of(as) + "]");
        }
    say(step("power", field("fates", listed(fates, [](const auto& text) {
                                return text;
                            }))));
    durable_ = std::move(now);
    open_.clear();
    head_.reset();
    starting_ = aside_ = true;
}
void journal_trace::died(const std::function<bool()>& given) {
    follow();
    tell_accepted(waiting_.size());
    std::vector<std::string> blocks;
    cut_short_.clear();
    std::vector<open_write> left;
    for (auto& one : open_)
        for (std::uint64_t from = 0; from != one.data.size(); from += unit) {
            const auto at = one.position + from;
            const auto data = one.data.substr(from, unit);
            if (data == durable_[one.file].substr(at, unit)) continue;
            // What had ended is there already.
            if (!one.ended) {
                if (!given()) continue;
                blocks.push_back(
                  "<<" + number(one.file + 1) + ", " + number(at / unit)
                  + ">>");
            }
            cut_short_.emplace(one.file, at / unit);
            left.push_back({one.file, at, data, {}, true});
        }
    std::string all;
    for (const auto& block : blocks)
        all += (all.empty() ? "" : ", ") + block;
    say(step("dies", field("given", "{" + all + "}")));
    open_ = std::move(left);
    head_.reset();
    starting_ = aside_ = true;
}
void journal_trace::leave_readable() {
    for (const auto& one : open_)
        with_.lay_readable(shard_.path(one.file), one.position, one.data);
}
void journal_trace::damage(std::uint32_t file, std::uint64_t block) {
    const bool was = std::exchange(aside_, true);
    shard_.flip(file, block * unit + 8);
    aside_ = was;
    say(step("damage", field("f", file + 1) + field("b", block)));
    durable_[file].replace(
      block * unit, unit, visible(file).substr(block * unit, unit));
}

std::vector<std::pair<std::uint32_t, std::uint64_t>>
journal_trace::held() const {
    std::vector<std::pair<std::uint32_t, std::uint64_t>> blocks;
    for (std::uint32_t file = 0; file != durable_.size(); ++file)
        for (std::uint64_t at = 0; at != durable_[file].size(); at += unit) {
            const std::pair block{file, at / unit};
            if (
              !zeros(std::string_view{durable_[file]}.substr(at, unit))
              && !cut_short_.contains(block))
                blocks.push_back(block);
        }
    return blocks;
}

void journal_trace::read(const journal_report& report) {
    follow();
    aside_ = false;
    const bool refused = report.verdict != journal_verdict::sound;
    auto fields = field("refused", refused ? "TRUE" : "FALSE");
    if (!refused) {
        constexpr std::array tails{"unwritten", "torn", "damaged"};
        head_.emplace(
          report.files.back().number, report.files.back().content_end.value());
        fields += field(
                    "tail",
                    text_of(tails.at(static_cast<std::size_t>(report.tail))))
                  + field("end", report.files.back().content_end.value() / unit)
                  + field("q", listed(report.files, [](const auto& file) {
                              return number(file.sequence);
                          }));
    }
    say(step("read", fields));
}
void journal_trace::serves(
  std::uint64_t number_of_start, const std::vector<group_log_ptr>& held) {
    // A start ends with its last footer. What was asked of the device since
    // then is the journal's that serves.
    const auto footers = shard_.config.file_bytes.value() - 3 * unit;
    const auto last = std::ranges::find_last_if(
      events_, [footers](const event& seen) {
          const auto* ended = std::get_if<write_ended>(&seen);
          return ended && ended->position >= footers;
      });
    if (last.empty()) throw std::logic_error("a start wrote no footer");
    std::deque<event> since(
      std::make_move_iterator(std::next(last.begin())),
      std::make_move_iterator(events_.end()));
    events_.erase(std::next(last.begin()), events_.end());
    follow();
    std::array<std::string, groups> now;
    now.fill("<<1, 0, 0, 0>>");
    for (const auto& group : held) {
        const auto summary = group->summary();
        now.at(group_of(group->id()) - 1) = listed(
          std::array<std::uint64_t, 4>{
            summary.first_index.value(),
            batch_at(group_of(group->id()), summary.prior_chain),
            summary.last_index.value(),
            batch_at(group_of(group->id()), summary.last_chain)},
          number);
    }
    say(step(
      "serve",
      field("no", number_of_start)
        + field("g", listed(now, [](const auto& text) { return text; }))));
    starting_ = false;
    events_ = std::move(since);
    follow();
}

std::string journal_trace::module() const {
    std::string text = "---- MODULE JournalTrace ----\nLines == <<\n";
    for (std::size_t i = 0; i != lines_.size(); ++i)
        text += "  " + lines_[i] + (i + 1 == lines_.size() ? "\n" : ",\n");
    return text + ">>\n====\n";
}

} // namespace kwaque::raft::testing::journal_simulation
