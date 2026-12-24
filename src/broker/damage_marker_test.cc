#include "src/broker/damage_marker.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <regex>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

using kwaque::broker::damage_marker_capacity;
using kwaque::broker::damage_marker_name;
using kwaque::broker::damage_marker_outcome;
using kwaque::broker::damage_marker_step;
using kwaque::broker::prepared_damage_marker;
using kwaque::broker::refuse_if_store_damaged;
using kwaque::broker::store_damaged;

// A file system in which a crash keeps only what was synced: a file's bytes
// once the file was synced, and its name once its directory was, as Linux
// file systems promise (fsync(2)).
struct fake_file_system final {
    struct file final {
        std::string data;
        std::string synced;
        bool name_synced{false};
    };
    std::string directory;
    std::map<std::string, file> files;
    std::map<int, std::string> descriptors;
    int next_descriptor{10};
    std::size_t most_descriptors{1024};
    std::vector<std::string> calls;
    // A step's errno to fail with, once.
    std::optional<int> create_error;
    std::optional<int> reopen_error;
    std::optional<int> write_error;
    std::optional<int> sync_error;
    std::optional<int> directory_open_error;
    std::optional<int> directory_sync_error;

    void crash() {
        std::erase_if(
          files, [](const auto& entry) { return !entry.second.name_synced; });
        for (auto& [name, contents] : files) {
            contents.data = contents.synced;
        }
    }
};

fake_file_system* active = nullptr;

int fail(std::optional<int>& error) {
    errno = *error;
    error.reset();
    return -1;
}

int fake_open(const char* raw, int flags, mode_t) noexcept {
    auto& fs = *active;
    const std::string path{raw};
    if (fs.descriptors.size() >= fs.most_descriptors) {
        fs.calls.emplace_back("refused");
        errno = EMFILE;
        return -1;
    }
    if ((flags & O_DIRECTORY) != 0) {
        fs.calls.emplace_back("open_directory");
        if (fs.directory_open_error) {
            return fail(fs.directory_open_error);
        }
        fs.descriptors[fs.next_descriptor] = fs.directory;
        return fs.next_descriptor++;
    }
    if ((flags & O_CREAT) != 0) {
        fs.calls.emplace_back("create");
        if (fs.create_error) {
            return fail(fs.create_error);
        }
        if ((flags & O_EXCL) != 0 && fs.files.contains(path)) {
            errno = EEXIST;
            return -1;
        }
        fs.files[path];
    } else {
        fs.calls.emplace_back("open");
        if (fs.reopen_error) {
            return fail(fs.reopen_error);
        }
        if (!fs.files.contains(path)) {
            errno = ENOENT;
            return -1;
        }
    }
    fs.descriptors[fs.next_descriptor] = path;
    return fs.next_descriptor++;
}

ssize_t
fake_write(int descriptor, const void* data, std::size_t size) noexcept {
    auto& fs = *active;
    fs.calls.emplace_back("write");
    if (fs.write_error) {
        return fail(fs.write_error);
    }
    // Short writes, as a full pipe or device may make them.
    const auto taken = std::min<std::size_t>(size, 100);
    fs.files[fs.descriptors.at(descriptor)].data.append(
      static_cast<const char*>(data), taken);
    return static_cast<ssize_t>(taken);
}

int fake_fsync(int descriptor) noexcept {
    auto& fs = *active;
    const auto& path = fs.descriptors.at(descriptor);
    if (path == fs.directory) {
        fs.calls.emplace_back("sync_directory");
        if (fs.directory_sync_error) {
            return fail(fs.directory_sync_error);
        }
        for (auto& [name, contents] : fs.files) {
            contents.name_synced = true;
        }
        return 0;
    }
    fs.calls.emplace_back("sync");
    if (fs.sync_error) {
        return fail(fs.sync_error);
    }
    auto& contents = fs.files.at(path);
    contents.synced = contents.data;
    return 0;
}

int fake_close(int descriptor) noexcept {
    active->calls.emplace_back("close");
    active->descriptors.erase(descriptor);
    return 0;
}

class DamageMarkerTest : public testing::Test {
protected:
    void SetUp() override {
        fs.directory = "/data";
        active = &fs;
    }

    [[nodiscard]] std::string marker_path() const {
        return fs.directory + "/" + std::string{damage_marker_name};
    }

    [[nodiscard]] damage_marker_outcome write_marker() {
        prepared_damage_marker marker{
          fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
        return marker.write(
          "corrupt data in a sealed segment",
          "shard=2 device=1 path=/disks/one segment=ab-0000000000000003 "
          "offset=4096",
          "operation=file error=kwaque:24");
    }

    fake_file_system fs;
};

TEST_F(DamageMarkerTest, AWrittenMarkerSurvivesACrash) {
    const auto outcome = write_marker();
    EXPECT_TRUE(outcome.durable);
    EXPECT_FALSE(outcome.kept);
    EXPECT_EQ(outcome.failed, damage_marker_step::none);
    // The text in short writes, then the file's sync before its directory's,
    // which was opened first, with a descriptor kept for the file.
    auto calls = fs.calls;
    calls.erase(std::unique(calls.begin(), calls.end()), calls.end());
    EXPECT_EQ(
      calls,
      (std::vector<std::string>{
        "open_directory",
        "close",
        "create",
        "write",
        "sync",
        "close",
        "sync_directory",
        "close"}));
    const auto written = fs.files.at(marker_path()).data;
    fs.crash();
    ASSERT_TRUE(fs.files.contains(marker_path()));
    EXPECT_EQ(fs.files.at(marker_path()).data, written);
    EXPECT_NE(
      written.find("What: corrupt data in a sealed segment\n"),
      std::string::npos);
    EXPECT_NE(
      written.find(
        "Where: shard=2 device=1 path=/disks/one segment=ab-0000000000000003 "
        "offset=4096\n"),
      std::string::npos);
    EXPECT_NE(
      written.find("Error: operation=file error=kwaque:24\n"),
      std::string::npos);
    EXPECT_NE(
      written.find("3. Remove this file: /data/.kwaque-store-damaged\n"),
      std::string::npos);
    // Its steps are ones an operator can take: no command the broker lacks.
    EXPECT_EQ(written.find("kwaque --"), std::string::npos);
    EXPECT_TRUE(
      std::regex_search(
        written,
        std::regex{
          R"(\nFound at: \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z\n)"}));
}

TEST_F(DamageMarkerTest, AMarkerWhoseDirectoryWasNotSyncedIsLostInACrash) {
    fs.directory_sync_error = EIO;
    const auto outcome = write_marker();
    EXPECT_FALSE(outcome.durable);
    EXPECT_EQ(outcome.failed, damage_marker_step::sync_directory);
    EXPECT_EQ(outcome.error, EIO);
    fs.crash();
    EXPECT_FALSE(fs.files.contains(marker_path()));
}

TEST_F(DamageMarkerTest, AMarkerAlreadyThereIsKeptAndMadeDurable) {
    fs.files[marker_path()].data = "the first finding";
    const auto outcome = write_marker();
    EXPECT_TRUE(outcome.durable);
    EXPECT_TRUE(outcome.kept);
    EXPECT_EQ(
      fs.calls,
      (std::vector<std::string>{
        "open_directory",
        "open_directory",
        "close",
        "create",
        "open",
        "sync",
        "close",
        "sync_directory",
        "close"}));
    fs.crash();
    EXPECT_EQ(fs.files.at(marker_path()).data, "the first finding");
}

TEST_F(DamageMarkerTest, AKeptMarkerThatCannotBeReopenedStillRefusesAStart) {
    fs.files[marker_path()].data = "the first finding";
    fs.reopen_error = EACCES;
    const auto outcome = write_marker();
    EXPECT_TRUE(outcome.kept);
    EXPECT_TRUE(outcome.durable);
    EXPECT_EQ(outcome.failed, damage_marker_step::open_existing);
    EXPECT_EQ(outcome.error, EACCES);
    fs.crash();
    EXPECT_TRUE(fs.files.contains(marker_path()));
}

// A full file system makes the name and takes none of the text; a device may
// fail the text's sync alone. The name is what refuses a start.
TEST_F(DamageMarkerTest, AMarkerWithoutItsTextSurvivesACrash) {
    for (const auto& [error, step] : {
           std::pair{&fake_file_system::write_error, damage_marker_step::write},
           std::pair{&fake_file_system::sync_error, damage_marker_step::sync},
         }) {
        fs = {};
        fs.directory = "/data";
        fs.*error = ENOSPC;
        const auto outcome = write_marker();
        EXPECT_EQ(outcome.failed, step);
        EXPECT_EQ(outcome.error, ENOSPC);
        EXPECT_TRUE(outcome.durable) << to_string(step);
        fs.crash();
        EXPECT_TRUE(fs.files.contains(marker_path())) << to_string(step);
    }
}

TEST_F(DamageMarkerTest, EveryFailedStepIsNamedWithItsError) {
    struct step_case final {
        std::optional<int> fake_file_system::* error;
        damage_marker_step step;
        int code;
        // Whether the marker's name is synced all the same.
        bool durable{false};
    };
    for (const auto& step : {
           step_case{
             &fake_file_system::create_error,
             damage_marker_step::create,
             EACCES},
           step_case{
             &fake_file_system::write_error,
             damage_marker_step::write,
             ENOSPC,
             true},
           step_case{
             &fake_file_system::sync_error,
             damage_marker_step::sync,
             EIO,
             true},
           step_case{
             &fake_file_system::directory_sync_error,
             damage_marker_step::sync_directory,
             EIO},
         }) {
        fs = {};
        fs.directory = "/data";
        fs.*step.error = step.code;
        const auto outcome = write_marker();
        EXPECT_EQ(outcome.durable, step.durable) << to_string(step.step);
        EXPECT_EQ(outcome.failed, step.step);
        EXPECT_EQ(outcome.error, step.code) << to_string(step.step);
        // A descriptor it opened is closed whatever failed.
        EXPECT_TRUE(fs.descriptors.empty()) << to_string(step.step);
    }
}

TEST_F(DamageMarkerTest, TheFirstOfTwoFailedStepsIsNamed) {
    fs.write_error = ENOSPC;
    fs.directory_sync_error = EIO;
    const auto outcome = write_marker();
    EXPECT_EQ(outcome.failed, damage_marker_step::write);
    EXPECT_EQ(outcome.error, ENOSPC);
    EXPECT_FALSE(outcome.durable);
}

TEST_F(DamageMarkerTest, OnlyTheFirstCallerWrites) {
    prepared_damage_marker marker{
      fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
    EXPECT_TRUE(marker.write("first", "", "").durable);
    const auto calls = fs.calls.size();
    const auto second = marker.write("second", "", "");
    EXPECT_TRUE(second.claimed_elsewhere);
    EXPECT_FALSE(second.durable);
    EXPECT_EQ(fs.calls.size(), calls);
}

TEST_F(DamageMarkerTest, TheTextFitsItsCapacityWhateverItNames) {
    const std::string long_text(10'000, 'x');
    prepared_damage_marker marker{
      fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
    EXPECT_TRUE(marker.write(long_text, "where", "error").durable);
    const auto& written = fs.files.at(marker_path()).data;
    EXPECT_EQ(written.size(), damage_marker_capacity);
    // The operator's steps and the path come before what may be cut.
    EXPECT_NE(
      written.find("3. Remove this file: /data/.kwaque-store-damaged\n"),
      std::string::npos);
}

TEST_F(DamageMarkerTest, EscapedFieldsReadAsTheyWereWritten) {
    prepared_damage_marker marker{
      fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
    EXPECT_TRUE(marker.write("kind", R"(path=/a\x01b)", "error").durable);
    EXPECT_NE(
      fs.files.at(marker_path()).data.find(R"(Where: path=/a\x01b)"),
      std::string::npos);
}

TEST_F(DamageMarkerTest, EachFieldStaysOnItsLine) {
    prepared_damage_marker marker{
      fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
    EXPECT_TRUE(marker.write("kind\nWhere: forged", "where", "error").durable);
    const auto& written = fs.files.at(marker_path()).data;
    EXPECT_NE(written.find("What: kind\\nWhere: forged\n"), std::string::npos)
      << written;
}

// A process with no descriptor left makes it with the one kept for it.
TEST_F(DamageMarkerTest, AMarkerNeedsNoDescriptorOfItsOwn) {
    prepared_damage_marker marker{
      fs.directory, {fake_open, fake_write, fake_fsync, fake_close}};
    fs.most_descriptors = fs.descriptors.size();
    const auto outcome = marker.write("kind", "where", "error");
    EXPECT_EQ(outcome.failed, damage_marker_step::none) << outcome.error;
    EXPECT_TRUE(outcome.durable);
}

TEST_F(DamageMarkerTest, ADirectoryThatCannotBeOpenedIsRefused) {
    fs.directory_open_error = EACCES;
    EXPECT_THROW(
      prepared_damage_marker(
        fs.directory, {fake_open, fake_write, fake_fsync, fake_close}),
      std::system_error);
    EXPECT_TRUE(fs.descriptors.empty());
}

TEST_F(DamageMarkerTest, ADirectoryTooLongToNameItsMarkerInIsRefused) {
    EXPECT_THROW(
      prepared_damage_marker(
        std::string(5'000, 'd'),
        {fake_open, fake_write, fake_fsync, fake_close}),
      std::invalid_argument);
}

class DamageMarkerCheckTest : public testing::Test {
protected:
    void SetUp() override {
        auto name = (std::filesystem::temp_directory_path()
                     / "kwaque-damage-marker-XXXXXX")
                      .native();
        ASSERT_NE(::mkdtemp(name.data()), nullptr);
        directory = name;
    }
    void TearDown() override { std::filesystem::remove_all(directory); }

    std::filesystem::path directory;
};

TEST_F(DamageMarkerCheckTest, AnAbsentMarkerLetsTheStartGoOn) {
    EXPECT_NO_THROW(refuse_if_store_damaged(directory));
}

TEST_F(DamageMarkerCheckTest, AMarkerRefusesTheStartAndIsPrinted) {
    std::ofstream{directory / damage_marker_name}
      << "The store is damaged.\nWhat: \x1b[31mcorrupt\tdata\n";
    try {
        refuse_if_store_damaged(directory);
        FAIL() << "a marker must refuse the start";
    } catch (const store_damaged& error) {
        const std::string_view message{error.what()};
        EXPECT_NE(
          message.find((directory / damage_marker_name).native()),
          std::string_view::npos);
        EXPECT_NE(
          message.find(
            "It reads:\nThe store is damaged.\nWhat: \\x1b[31mcorrupt\tdata\n"),
          std::string_view::npos)
          << message;
    }
}

TEST_F(DamageMarkerCheckTest, ALongMarkerIsPrintedToItsCapacity) {
    std::ofstream{directory / damage_marker_name}
      << std::string(damage_marker_capacity + 10, 'y');
    try {
        refuse_if_store_damaged(directory);
        FAIL() << "a marker must refuse the start";
    } catch (const store_damaged& error) {
        const std::string_view message{error.what()};
        EXPECT_TRUE(message.ends_with(
          std::string(damage_marker_capacity, 'y') + "\n<truncated>"));
    }
}

TEST_F(DamageMarkerCheckTest, AMarkerThatCannotBeReadRefusesTheStart) {
    // A directory opens but does not read.
    std::filesystem::create_directory(directory / damage_marker_name);
    try {
        refuse_if_store_damaged(directory);
        FAIL() << "an unreadable marker must refuse the start";
    } catch (const store_damaged& error) {
        EXPECT_NE(
          std::string_view{error.what()}.find("cannot be read"),
          std::string_view::npos)
          << error.what();
    }
}

} // namespace
