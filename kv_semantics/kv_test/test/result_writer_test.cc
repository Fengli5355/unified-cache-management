// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#include "result_writer.h"
#include <chrono>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <future>
#include <gtest/gtest.h>
#include <iomanip>
#include <sstream>

namespace kv::bench {
namespace {

std::string ReadFile(const std::filesystem::path& path)
{
    std::ifstream file(path);
    std::ostringstream contents;
    contents << file.rdbuf();
    return contents.str();
}

class ResultWriterTest : public testing::Test {
protected:
    void SetUp() override
    {
        const auto start = std::chrono::steady_clock::now().time_since_epoch().count();
        const auto tempDir = std::filesystem::temp_directory_path();
        for (std::uint64_t suffix = 0; ; ++suffix) {
            const auto candidate = tempDir / ("kv-test-reports-" + std::to_string(start) + "-" +
                                              std::to_string(suffix));
            std::error_code error;
            if (std::filesystem::create_directory(candidate, error)) {
                root_ = candidate;
                return;
            }
            ASSERT_FALSE(error) << error.message();
        }
    }

    void TearDown() override
    {
        if (root_.empty()) { return; }
        std::error_code error;
        std::filesystem::remove_all(root_, error);
        EXPECT_FALSE(error) << error.message();
    }

    std::filesystem::path root_;
};

TEST_F(ResultWriterTest, KeepsTimestampOnlyNameWhenAvailable)
{
    OutputConfig config;
    const auto output = root_ / "nested" / "reports";
    config.path = output.string();
    ResultWriter writer;
    ASSERT_TRUE(writer.Open(config).Ok());
    ASSERT_TRUE(writer.WriteSummary({}, {}).Ok());

    unsigned reports = 0;
    for (const auto& entry : std::filesystem::directory_iterator(output)) {
        if (!entry.is_directory()) { continue; }
        ++reports;
        EXPECT_EQ(entry.path().filename().string().size(), std::string("run-YYYYMMDD-HHMMSS").size());
        EXPECT_TRUE(std::filesystem::is_regular_file(entry.path() / "report.html"));
    }
    EXPECT_EQ(reports, 1U);
}

TEST_F(ResultWriterTest, ConcurrentWritersKeepBothReportsWhenNamesCollide)
{
    OutputConfig config;
    config.path = root_.string();
    const auto now = std::chrono::system_clock::now();
    // Occupy the timestamp and first suffix across the seconds around launch.
    for (int offset = -1; offset <= 10; ++offset) {
        const auto time = std::chrono::system_clock::to_time_t(now + std::chrono::seconds(offset));
        std::tm localTime{};
#ifdef _WIN32
        localtime_s(&localTime, &time);
#else
        localtime_r(&time, &localTime);
#endif
        std::ostringstream name;
        name << std::put_time(&localTime, "run-%Y%m%d-%H%M%S");
        const auto occupied = root_ / name.str();
        ASSERT_TRUE(std::filesystem::create_directory(occupied));
        std::ofstream(occupied / "summary.txt") << "previous run";
        std::ofstream(root_ / (name.str() + "-1")) << "occupied suffix";
    }

    ResultWriter first;
    ResultWriter second;
    std::promise<void> launch;
    auto ready = launch.get_future();
    auto firstOpen = std::async(std::launch::async, [&] {
        ready.wait();
        return first.Open(config);
    });
    launch.set_value();
    const auto secondOpen = second.Open(config);
    ASSERT_TRUE(firstOpen.get().Ok());
    ASSERT_TRUE(secondOpen.Ok());

    CommandOptions storeOptions;
    storeOptions.command = CommandType::STORE;
    CommandOptions retrieveOptions;
    retrieveOptions.command = CommandType::RETRIEVE;
    std::promise<void> write;
    auto writeReady = write.get_future();
    auto firstSummary = std::async(std::launch::async, [&] {
        writeReady.wait();
        return first.WriteSummary(storeOptions, {});
    });
    write.set_value();
    const auto secondStatus = second.WriteSummary(retrieveOptions, {});
    const auto firstStatus = firstSummary.get();
    ASSERT_TRUE(firstStatus.Ok()) << firstStatus.message;
    ASSERT_TRUE(secondStatus.Ok()) << secondStatus.message;

    unsigned stores = 0;
    unsigned retrieves = 0;
    const auto index = ReadFile(root_ / "index.html");
    unsigned links = 0;
    for (auto linkAt = index.find(">open report</a>"); linkAt != std::string::npos;
         linkAt = index.find(">open report</a>", linkAt + 1)) {
        ++links;
    }
    EXPECT_EQ(links, 2U);
    for (const auto& entry : std::filesystem::directory_iterator(root_)) {
        if (!entry.is_directory()) { continue; }
        const auto name = entry.path().filename().string();
        const auto summary = ReadFile(entry.path() / "summary.txt");
        if (name.size() == std::string("run-YYYYMMDD-HHMMSS").size()) {
            EXPECT_EQ(summary, "previous run");
            continue;
        }
        EXPECT_TRUE(std::filesystem::is_regular_file(entry.path() / "summary.json"));
        EXPECT_TRUE(std::filesystem::is_regular_file(entry.path() / "report.html"));
        const auto link = "href=\"" + name + "/report.html\">open report</a>";
        const auto linkAt = index.find(link);
        ASSERT_NE(linkAt, std::string::npos) << name;
        EXPECT_EQ(index.find(link, linkAt + link.size()), std::string::npos) << name;
        stores += summary.find("command: store\n") != std::string::npos;
        retrieves += summary.find("command: retrieve\n") != std::string::npos;
    }
    EXPECT_EQ(stores, 1U);
    EXPECT_EQ(retrieves, 1U);
}

}  // namespace
}  // namespace kv::bench
