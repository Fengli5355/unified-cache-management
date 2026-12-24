// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#include "bench_runner.h"
#include "arg_parser.h"
#include <algorithm>
#include <chrono>
#include <functional>
#include <gtest/gtest.h>
#include <limits>
#include <memory>
#include <map>
#include <set>
#include <thread>
#include <tuple>
#include <utility>
#include "key_value_generator.h"
#include "kv_client_runner.h"
#include "kv_metrics/metrics.h"

namespace kv::bench {
namespace {
struct State {
    std::map<TaskId, std::chrono::steady_clock::time_point> started;
    std::map<TaskId, std::set<std::uintptr_t>> addresses;
    std::set<CacheKey> keys;
    std::vector<std::vector<CacheKey>> submittedKeys;
    std::function<bool(TaskId, int)> checkCompletion;
    std::function<void(TaskId, TaskResult&)> adjustResult;
    std::vector<std::pair<TaskId, int>> waits;
    std::size_t peakInflight{0};
    std::uint64_t completionDelayUs{0};
    std::uint64_t submissionDelayUs{0};
    bool neverCompletes{false};
    int submits{0};
    int checks{0};
    int unregisters{0};
    int shutdowns{0};
    bool failSubmit{false};
    bool failWait{true};
    StatusCode waitError{StatusCode::TIMEOUT};
};
class Client final : public KvClient {
public:
    explicit Client(std::shared_ptr<State> state) : state_(std::move(state)) {}
    kv::Status Init(const KvClientConfig&) override { return kv::Status::OK(); }
    kv::Status Shutdown() override
    {
        ++state_->shutdowns;
        return kv::Status::OK();
    }
    kv::Status StoreAsync(const std::vector<KVBuffer>& entries, TaskId& id,
                          std::function<kv::Status()>) override
    {
        id = ++state_->submits;
        if (state_->failSubmit && id == 2) {
            return kv::Status::Error(StatusCode::RESOURCE_BUSY, "submit failed");
        }
        const auto now = std::chrono::steady_clock::now();
        state_->started[id] = now;
        auto& keys = state_->submittedKeys.emplace_back();
        std::set<std::uintptr_t> addresses;
        for (const auto& entry : entries) {
            keys.push_back(entry.key);
            state_->keys.insert(entry.key);
            const auto address = entry.buffer.region.addr;
            EXPECT_TRUE(addresses.insert(address).second);
            EXPECT_NE(entry.buffer.handle, kv::kInvalidMRHandle);
            for (const auto& active : state_->addresses) {
                EXPECT_EQ(active.second.count(address), 0U);
            }
        }
        state_->addresses.emplace(id, std::move(addresses));
        state_->peakInflight = std::max(state_->peakInflight, state_->started.size());
        if (state_->submissionDelayUs != 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(state_->submissionDelayUs));
        }
        return kv::Status::OK();
    }
    kv::Status LoadAsync(const std::vector<KVBuffer>& entries, TaskId& id) override
    {
        return StoreAsync(entries, id, {});
    }
    kv::Status QueryAsync(const std::vector<CacheKey>&, TaskId&) override
    {
        return kv::Status::OK();
    }
    kv::Status DeleteAsync(const std::vector<CacheKey>&, TaskId&) override
    {
        return kv::Status::OK();
    }
    bool Check(TaskId id) override
    {
        ++state_->checks;
        const auto startedAt = state_->started.at(id);
        if (state_->checkCompletion) { return state_->checkCompletion(id, state_->submits); }
        return !state_->neverCompletes &&
            std::chrono::steady_clock::now() - startedAt >=
                std::chrono::microseconds(state_->completionDelayUs);
    }
    kv::Status Wait(TaskId id, std::uint64_t, TaskResult& result) override
    {
        state_->waits.emplace_back(id, state_->submits);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        state_->started.erase(id);
        const auto entryCount = state_->addresses.at(id).size();
        state_->addresses.erase(id);
        result.status = state_->waits.size() == 2 && state_->failWait
                            ? kv::Status::Error(state_->waitError, "wait failed")
                            : kv::Status::OK();
        result.entryStatus.assign(entryCount, result.status);
        if (state_->adjustResult) { state_->adjustResult(id, result); }
        return result.status;
    }
    kv::Status RegisterRegions(const std::vector<MemoryRegion>& regions,
                               std::vector<RegisteredMemory>& registered) override
    {
        for (const auto& region : regions) {
            RegisteredMemory memory;
            memory.region = region;
            memory.handle = registered.size() + 1;
            registered.push_back(memory);
        }
        return kv::Status::OK();
    }
    kv::Status UnregisterRegions(const std::vector<MRHandle>&) override
    {
        EXPECT_TRUE(state_->started.empty());
        ++state_->unregisters;
        return kv::Status::OK();
    }

private:
    std::shared_ptr<State> state_;
};
KvTestConfig Config()
{
    KvTestConfig config;
    TransportConfig transport;
    // No device provider: exercise host payloads without NPU dependencies.
    transport.providerType = TransProviderType::UNSUPPORTED;
    config.asuClientConfig.transportConfigs.push_back(transport);
    config.bench.op = BenchOpType::STORE;
    config.bench.ioSize = 512;
    config.bench.ioIntervalUs = 1;
    config.bench.ioCount = 3;
    config.memoryMaxBytes = 4096;
    return config;
}
void CheckPartialMetrics(const CommandResult& result)
{
    EXPECT_FALSE(result.status.Ok());
    EXPECT_EQ(result.benchMetrics.completedOperations, 2U);
    EXPECT_EQ(result.benchMetrics.completedEntries, 2U);
    EXPECT_EQ(result.benchMetrics.completedBytes, 1024U);
    EXPECT_EQ(result.benchMetrics.errorCount, 1U);
    EXPECT_GT(result.benchMetrics.elapsedSec, 0.0);
    EXPECT_GT(result.benchMetrics.avgBandwidthBytesPerSec, 0.0);
    EXPECT_GT(result.benchMetrics.latency.avgUs, 0.0);
    ASSERT_FALSE(result.benchMetrics.realtimeSamples.empty());
    EXPECT_EQ(result.benchMetrics.realtimeSamples.back().errorCount, 1U);
}
TEST(BenchRunnerTest, TimeoutContinuesAndFinalizesMetrics)
{
    auto state = std::make_shared<State>();
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_FALSE(BenchRunner().Run({}, Config(), runner, result).Ok());
    CheckPartialMetrics(result);
    EXPECT_EQ(result.taskResult.status.code, StatusCode::TIMEOUT);
    EXPECT_EQ(state->submits, 3);
    EXPECT_EQ(state->waits.size(), 3U);
    EXPECT_EQ(state->checks, 3);
    EXPECT_EQ(state->unregisters, 3);
    EXPECT_EQ(state->shutdowns, 0);
    EXPECT_TRUE(runner.Shutdown().Ok());
}
TEST(BenchRunnerTest, CompletionErrorContinuesAndFinalizesMetrics)
{
    auto state = std::make_shared<State>();
    state->waitError = StatusCode::IO_ERROR;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_FALSE(BenchRunner().Run({}, Config(), runner, result).Ok());
    CheckPartialMetrics(result);
    EXPECT_EQ(result.taskResult.status.code, StatusCode::IO_ERROR);
    EXPECT_EQ(state->submits, 3);
    EXPECT_EQ(state->waits.size(), 3U);
    EXPECT_EQ(state->unregisters, 3);
}
TEST(BenchRunnerTest, WarmupFailureContinuesIntoMeasuredPhase)
{
    auto state = std::make_shared<State>();
    KvClientRunner runner(std::make_unique<Client>(state));
    auto config = Config();
    config.bench.warmupSec = 1;
    config.memoryMaxBytes = 128 * config.bench.ioSize;
    CommandResult result;
    EXPECT_TRUE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_TRUE(result.status.Ok());
    EXPECT_EQ(result.benchMetrics.concurrency, 128U);
    EXPECT_EQ(state->unregisters, 128);
    EXPECT_EQ(result.benchMetrics.completedOperations, 3U);
    EXPECT_EQ(result.benchMetrics.errorCount, 0U);
    EXPECT_FALSE(result.benchMetrics.realtimeSamples.empty());
}
TEST(BenchRunnerTest, SuccessfulRunUnregistersBuffersAndFinalizesStatistics)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_TRUE(BenchRunner().Run({}, Config(), runner, result).Ok());
    EXPECT_EQ(result.benchMetrics.concurrency, 3U);
    EXPECT_EQ(state->unregisters, 3);
    EXPECT_EQ(result.benchMetrics.completedOperations, 3U);
    EXPECT_EQ(result.benchMetrics.completedBytes, 1536U);
    EXPECT_GT(result.benchMetrics.avgBandwidthBytesPerSec, 0.0);
}

TEST(BenchRunnerTest, SubmissionFailureFinalizesPartialMetricsAndUnregisters)
{
    auto state = std::make_shared<State>();
    state->failSubmit = true;
    state->failWait = false;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_FALSE(BenchRunner().Run({}, Config(), runner, result).Ok());
    CheckPartialMetrics(result);
    EXPECT_EQ(state->waits.size(), 2U);
    EXPECT_EQ(state->unregisters, 3);
    EXPECT_GT(result.benchMetrics.avgSubmitIntervalUs, 0.0);
}

TEST(BenchRunnerTest, PollsBetweenOverdueSubmissionsWithoutScanningTheWindow)
{
    auto config = Config();
    config.bench.ioCount = 8;
    config.asuClientConfig.defaultWaitTimeoutMs = 1000;
    auto state = std::make_shared<State>();
    state->failWait = false;
    state->submissionDelayUs = 1000;
    std::map<int, int> checksBySubmit;
    state->checkCompletion = [&](TaskId id, int submits) {
        ++checksBySubmit[submits];
        return id == 2 || submits == 8;
    };
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;

    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
    ASSERT_EQ(state->waits.size(), 8U);
    EXPECT_EQ(state->waits.front().first, 2U);
    EXPECT_LT(state->waits.front().second, 8);
    for (int submits = 1; submits < 8; ++submits) {
        EXPECT_LE(checksBySubmit[submits], 1) << "after submission " << submits;
    }
}

TEST(BenchRunnerTest, RevisitsOldestTaskDuringContinualOverdueSubmissions)
{
    constexpr int requestCount = 8;
    auto config = Config();
    config.bench.ioCount = requestCount;
    config.asuClientConfig.defaultWaitTimeoutMs = 1000;
    auto state = std::make_shared<State>();
    state->failWait = false;
    state->submissionDelayUs = 1000;
    int firstTaskChecks = 0;
    state->checkCompletion = [&](TaskId id, int) {
        return id != 1 || ++firstTaskChecks > 1;
    };
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;

    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
    ASSERT_EQ(state->waits.size(), requestCount);
    const auto firstTaskWait = std::find_if(state->waits.begin(), state->waits.end(),
        [](const auto& wait) { return wait.first == 1; });
    ASSERT_NE(firstTaskWait, state->waits.end());
    EXPECT_LE(firstTaskWait->second, requestCount / 2);
}

TEST(BenchRunnerTest, DurationEndsBeforeAnIntervalTooLargeForTheClock)
{
    auto config = Config();
    config.bench.ioCount = 0;
    config.bench.durationSec = 1;
    config.bench.ioIntervalUs = std::numeric_limits<std::chrono::microseconds::rep>::max();
    config.memoryMaxBytes = 128 * config.bench.ioSize;
    auto state = std::make_shared<State>();
    state->failWait = false;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;

    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
    EXPECT_EQ(state->submits, 1);
    EXPECT_EQ(result.benchMetrics.avgSubmitIntervalUs, 0.0);
}

TEST(BenchRunnerTest, PreparationErrorsDoNotCountAsSubmissions)
{
    auto config = Config();
    config.bench.keyPrefix = "too-long-for-a-kv-key";
    auto state = std::make_shared<State>();
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;

    EXPECT_FALSE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(state->submits, 0);
    EXPECT_EQ(result.benchMetrics.errorCount, config.bench.ioCount);
    EXPECT_EQ(result.benchMetrics.avgSubmitIntervalUs, 0.0);
}

class SyncBenchWindowTest : public testing::TestWithParam<int> {};

TEST_P(SyncBenchWindowTest, RefillsAtConfiguredDepth)
{
    const int windowSize = GetParam();
    const auto releasedTask = static_cast<TaskId>(std::max(windowSize / 2, 1));
    auto config = Config();
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = 2;
    config.bench.ioCount = windowSize * config.bench.batchSize + 1;
    config.bench.concurrency = windowSize;
    config.asuClientConfig.defaultWaitTimeoutMs = 1000;
    config.memoryMaxBytes = windowSize * config.bench.batchSize * config.bench.ioSize;

    auto state = std::make_shared<State>();
    state->failWait = false;
    std::set<TaskId> fullWindowChecks;
    state->checkCompletion = [&](TaskId id, int submits) {
        if (submits > windowSize) { return true; }
        if (submits < windowSize) { return false; }
        // Report every task unfinished at capacity, then release one task while
        // all the other slots stay busy until another request takes its slot.
        if (fullWindowChecks.size() == static_cast<std::size_t>(windowSize)) { return id == releasedTask; }
        fullWindowChecks.insert(id);
        return false;
    };

    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
    EXPECT_EQ(fullWindowChecks.size(), windowSize);
    ASSERT_EQ(state->waits.size(), windowSize + 1);
    EXPECT_EQ(state->waits.front(), std::make_pair(releasedTask, windowSize));
    EXPECT_EQ(state->waits[1].second, windowSize + 1);
    EXPECT_EQ(state->peakInflight, windowSize);
    EXPECT_EQ(state->unregisters, windowSize);
    EXPECT_EQ(result.benchMetrics.concurrency, windowSize);
    EXPECT_EQ(result.benchMetrics.completedOperations, windowSize + 1);
    EXPECT_EQ(result.benchMetrics.completedEntries, config.bench.ioCount);
    EXPECT_EQ(state->submittedKeys.back().size(), 1U);
}

INSTANTIATE_TEST_SUITE_P(ConfiguredConcurrency, SyncBenchWindowTest, testing::Values(1, 4, 128, 129));

TEST(BenchRunnerTest, AsyncCompletesOverlappingRequestsWithIndependentBuffers)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    state->completionDelayUs = 6000;
    auto config = Config();
    config.bench.executionMode = "async";
    config.bench.ioIntervalUs = 2000;
    config.asuClientConfig.defaultWaitTimeoutMs = 10;
    config.bench.ioCount = 12;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_TRUE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(result.benchMetrics.concurrency, 6U);
    EXPECT_GT(state->peakInflight, 1U);
    EXPECT_LE(state->peakInflight, 6U);
    EXPECT_EQ(state->waits.size(), 12U);
    EXPECT_TRUE(state->started.empty());
    EXPECT_EQ(state->unregisters, 6);

}
TEST(BenchRunnerTest, AsyncRegistrationKeysAreIndependentOfPoolSize)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    auto config = Config();
    config.bench.executionMode = "async";
    config.bench.concurrency = 1;
    config.bench.keyPrefix = "1234567";
    config.bench.cycleKeyCount = 2;
    config.bench.ioIntervalUs = 1000;
    config.asuClientConfig.defaultWaitTimeoutMs = 10;
    config.memoryMaxBytes = 16384;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(result.benchMetrics.concurrency, 11U);
    EXPECT_EQ(state->submits, 3);
    EXPECT_EQ(state->keys.size(), 2U);
    EXPECT_EQ(state->unregisters, 11);
}
TEST(BenchRunnerTest, AsyncExpiryReusesSlotsAndContinuesSubmitting)
{
    auto state = std::make_shared<State>();
    state->neverCompletes = true;
    auto config = Config();
    config.bench.executionMode = "async";
    config.bench.ioIntervalUs = 1000;
    config.asuClientConfig.defaultWaitTimeoutMs = 4;
    config.bench.ioCount = 15;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_FALSE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(result.benchMetrics.concurrency, 5U);
    EXPECT_EQ(result.benchMetrics.errorCount, 15U);
    EXPECT_EQ(result.benchMetrics.completedBytes, 0U);
    EXPECT_EQ(state->submits, 15);
    EXPECT_EQ(state->waits.size(), 15U);
    EXPECT_LE(state->peakInflight, 5U);
    EXPECT_TRUE(state->started.empty());
    EXPECT_EQ(state->unregisters, 5);
}
TEST(BenchRunnerTest, UniqueKeysDoNotWrapInSyncMode)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    auto config = Config();
    config.bench.keyMode = "unique";
    config.bench.ioCount = 40;
    config.memoryMaxBytes = config.bench.ioCount * config.bench.ioSize;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_TRUE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(state->keys.size(), 40U);
    EXPECT_EQ(result.benchMetrics.concurrency, 40U);
    EXPECT_EQ(state->unregisters, 40);
}

TEST(BenchRunnerTest, SyncRejectsPoolAboveMemoryLimitBeforeSubmitting)
{
    auto state = std::make_shared<State>();
    auto config = Config();
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = 2;
    config.bench.concurrency = 4;
    config.bench.ioCount = 9;
    config.memoryMaxBytes = 4 * 2 * config.bench.ioSize - 1;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    const auto status = BenchRunner().Run({}, config, runner, result);
    EXPECT_FALSE(status.Ok());
    EXPECT_NE(status.message.find("limits.memory_max_bytes"), std::string::npos);
    EXPECT_EQ(state->submits, 0);
}

TEST(BenchRunnerTest, RejectsZeroConfiguredConcurrency)
{
    auto state = std::make_shared<State>();
    auto config = Config();
    config.bench.concurrency = 0;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    const auto status = BenchRunner().Run({}, config, runner, result);
    EXPECT_FALSE(status.Ok());
    EXPECT_EQ(status.message, "bench concurrency must be greater than zero");
    EXPECT_EQ(state->submits, 0);
}

TEST(BenchRunnerTest, SyncRejectsPoolByteOverflowBeforeSubmitting)
{
    auto state = std::make_shared<State>();
    auto config = Config();
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = std::numeric_limits<std::uint32_t>::max();
    config.bench.concurrency = std::numeric_limits<std::uint32_t>::max();
    config.bench.ioCount = std::numeric_limits<std::uint64_t>::max();
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    const auto status = BenchRunner().Run({}, config, runner, result);
    EXPECT_FALSE(status.Ok());
    EXPECT_EQ(status.message, "bench buffer pool bytes overflow uint64");
    EXPECT_EQ(state->submits, 0);
}

TEST(BenchRunnerTest, AsyncRejectsPoolAboveMemoryLimitBeforeSubmitting)
{
    auto state = std::make_shared<State>();
    auto config = Config();
    config.bench.executionMode = "async";
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    const auto status = BenchRunner().Run({}, config, runner, result);
    EXPECT_FALSE(status.Ok());
    EXPECT_NE(status.message.find("limits.memory_max_bytes"), std::string::npos);
    EXPECT_EQ(state->submits, 0);
}

TEST(BenchRunnerTest, AsyncRejectsWindowAboveSupportedRangeAfterAddingHeadroom)
{
    auto state = std::make_shared<State>();
    auto config = Config();
    config.bench.executionMode = "async";
    config.asuClientConfig.defaultWaitTimeoutMs = 4'000'000;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    const auto status = BenchRunner().Run({}, config, runner, result);
    EXPECT_FALSE(status.Ok());
    EXPECT_EQ(status.message, "bench in-flight buffer count exceeds supported range");
    EXPECT_EQ(state->submits, 0);
}
TEST(BenchRunnerTest, AsyncPartialBatchUsesRegisteredSlotPrefix)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    auto config = Config();
    config.bench.executionMode = "async";
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = 2;
    config.bench.ioIntervalUs = 2000;
    config.asuClientConfig.defaultWaitTimeoutMs = 2;
    config.bench.ioCount = 3;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    EXPECT_TRUE(BenchRunner().Run({}, config, runner, result).Ok());
    EXPECT_EQ(result.benchMetrics.completedEntries, 3U);
    EXPECT_EQ(state->submits, 2);
}
TEST(BenchRunnerTest, ParsesExecutionKeyModeAndIntervalWithBenchPrefix)
{
    std::vector<std::string> args = {"kv-test", "bench", "store", "--execution-mode",
        "async", "--key-mode", "unique", "--io-interval-us", "2000", "--prefix", "run1", "--count", "20", "--cycle-key-count", "5"};
    std::vector<char*> argv;
    for (auto& arg : args) { argv.push_back(arg.data()); }
    CommandOptions options;
    ASSERT_TRUE(ArgParser().Parse(static_cast<int>(argv.size()), argv.data(), options).Ok());
    EXPECT_EQ(options.executionMode, "async");
    EXPECT_EQ(options.keyMode, "unique");
    EXPECT_EQ(options.ioIntervalUs, 2000U);
    EXPECT_EQ(options.ioCount, 20U);
    EXPECT_EQ(options.cycleKeyCount, 5U);
    EXPECT_EQ(options.keyPrefix, "run1");
    args[4] = "invalid";
    argv.clear();
    for (auto& arg : args) { argv.push_back(arg.data()); }
    EXPECT_FALSE(ArgParser().Parse(static_cast<int>(argv.size()), argv.data(), options).Ok());
}
TEST(BenchRunnerTest, CycleRangeIsIndependentOfSingleIoConfiguration)
{
    auto state = std::make_shared<State>();
    state->failWait = false;
    auto config = Config();
    config.count = 1000;
    config.keyPrefix = "single-io";
    config.bench.cycleKeyCount = 5;
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = 2;
    config.bench.ioCount = 12;
    config.memoryMaxBytes = config.bench.ioCount * config.bench.ioSize;
    KvClientRunner runner(std::make_unique<Client>(state));
    CommandResult result;
    ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
    EXPECT_EQ(state->keys.size(), 5U);
    EXPECT_EQ(result.benchMetrics.completedEntries, 12U);
    for (const auto& key : state->keys) {
        EXPECT_EQ(key.front(), static_cast<std::byte>('b'));
    }
}

class BenchBatchTest : public testing::TestWithParam<std::tuple<const char*, std::uint64_t>> {};

TEST_P(BenchBatchTest, SubmitsFullBatchesAndCountTailInKeyOrder)
{
    const auto [mode, cycleKeyCount] = GetParam();
    constexpr std::uint64_t batchSize = 64;
    auto config = Config();
    config.bench.op = BenchOpType::BATCH_STORE;
    config.bench.batchSize = batchSize;
    config.bench.executionMode = mode;
    config.bench.keyMode = cycleKeyCount == 0 ? "unique" : "cycle";
    config.bench.cycleKeyCount = cycleKeyCount == 0 ? 1 : cycleKeyCount;
    config.bench.ioIntervalUs = 2000;
    config.asuClientConfig.defaultWaitTimeoutMs = 100;
    config.memoryMaxBytes = 2U * 1024 * 1024;

    const auto shortCount = cycleKeyCount == 0 ? 1 : cycleKeyCount;
    for (const auto count : {std::uint64_t{145}, shortCount}) {
        SCOPED_TRACE(count);
        config.bench.ioCount = count;
        // Actual keys fit in one digit in these short ranges. Placeholder
        // registration keys must never require more digits than that.
        config.bench.keyPrefix = cycleKeyCount == 1 || count == 1 ? "1234567" : "bench";
        auto state = std::make_shared<State>();
        state->failWait = false;
        state->completionDelayUs = 5000;
        KvClientRunner runner(std::make_unique<Client>(state));
        CommandResult result;

        ASSERT_TRUE(BenchRunner().Run({}, config, runner, result).Ok()) << result.status.message;
        const auto batchCount = (count + batchSize - 1) / batchSize;
        if (config.bench.executionMode == "sync") {
            EXPECT_EQ(result.benchMetrics.concurrency, batchCount);
        }
        EXPECT_EQ(result.benchMetrics.completedOperations, batchCount);
        EXPECT_EQ(result.benchMetrics.completedEntries, count);
        EXPECT_EQ(result.benchMetrics.completedBytes, count * config.bench.ioSize);
        EXPECT_EQ(result.benchMetrics.errorCount, 0U);
        if (batchCount > 1) {
            EXPECT_GE(result.benchMetrics.avgSubmitIntervalUs, config.bench.ioIntervalUs);
        } else {
            EXPECT_EQ(result.benchMetrics.avgSubmitIntervalUs, 0.0);
        }
        ASSERT_EQ(state->submittedKeys.size(), batchCount);
        std::uint64_t index = 0;
        for (const auto& batch : state->submittedKeys) {
            ASSERT_EQ(batch.size(), std::min(batchSize, count - index));
            for (const auto& key : batch) {
                CacheKey expected{};
                const auto keyIndex = cycleKeyCount == 0 ? index : index % cycleKeyCount;
                ASSERT_TRUE(StringToCacheKey(config.bench.keyPrefix + std::to_string(keyIndex),
                                             "expected", expected).Ok());
                EXPECT_EQ(key, expected) << "IO index " << index;
                ++index;
            }
        }
        EXPECT_EQ(index, count);
    }
}

INSTANTIATE_TEST_SUITE_P(
    SyncAndAsync, BenchBatchTest,
    testing::Combine(testing::Values("sync", "async"),
                     testing::Values(1ULL, 63ULL, 64ULL, 65ULL, 128ULL, 0ULL)));

class BenchByteCounters final : public metrics::KvMetricsBackend {
public:
    struct Counter {
        double bytes{0.0};
        std::size_t updates{0};
    };

    void UpdateStats(metrics::CachedMetric& metric, double value) noexcept override
    {
        if (metric.Name() == "kv_test_bench_store_bytes_total") {
            store.bytes += value;
            ++store.updates;
        } else if (metric.Name() == "kv_test_bench_retrieve_bytes_total") {
            retrieve.bytes += value;
            ++retrieve.updates;
        }
    }

    void UpdateStats(const metrics::MetricUpdate* updates, std::size_t count) noexcept override
    {
        for (std::size_t i = 0; i < count; ++i) {
            if (updates[i].metric != nullptr) { UpdateStats(*updates[i].metric, updates[i].value); }
        }
    }

    Counter store;
    Counter retrieve;
};

class BenchBatchMetricsTest : public testing::TestWithParam<const char*> {
protected:
    void SetUp() override
    {
        config.bench.op = BenchOpType::MIX;
        config.bench.readRatio = 2;
        config.bench.writeRatio = 98;
        config.bench.batchSize = 2;
        config.bench.executionMode = GetParam();
        config.bench.ioIntervalUs = 2000;
        config.asuClientConfig.defaultWaitTimeoutMs = 100;
        config.memoryMaxBytes = 64 * 1024;
        state->failWait = false;
        ASSERT_TRUE(metrics::InstallBackend(counters));
    }

    void TearDown() override { metrics::Shutdown(); }

    Status Run(std::uint64_t count, CommandResult& result)
    {
        config.bench.ioCount = count;
        KvClientRunner runner(std::make_unique<Client>(state));
        return BenchRunner().Run({}, config, runner, result);
    }

    KvTestConfig config = Config();
    std::shared_ptr<State> state = std::make_shared<State>();
    std::shared_ptr<BenchByteCounters> counters = std::make_shared<BenchByteCounters>();
};

void PartiallyFailBatch(TaskResult& result)
{
    result.status = kv::Status::Error(StatusCode::PARTIAL_FAILED, "partially failed batch");
    result.entryStatus.back() = kv::Status::Error(StatusCode::IO_ERROR, "failed entry");
}

TEST_P(BenchBatchMetricsTest, CreditsOnlySuccessfulReadAndWriteBatchesIncludingShortTail)
{
    state->adjustResult = [](TaskId id, TaskResult& result) {
        if (id == 2 || id == 3) { PartiallyFailBatch(result); }
    };
    CommandResult result;

    EXPECT_FALSE(Run(7, result).Ok());
    EXPECT_EQ(result.taskResult.status.code, StatusCode::PARTIAL_FAILED);
    EXPECT_EQ(result.benchMetrics.completedOperations, 2U);
    EXPECT_EQ(result.benchMetrics.completedEntries, 3U);
    EXPECT_EQ(result.benchMetrics.completedBytes, 3 * config.bench.ioSize);
    EXPECT_EQ(result.benchMetrics.errorCount, 2U);
    EXPECT_EQ(counters->retrieve.bytes, 2 * config.bench.ioSize);
    EXPECT_EQ(counters->retrieve.updates, 1U);
    EXPECT_EQ(counters->store.bytes, config.bench.ioSize);
    EXPECT_EQ(counters->store.updates, 1U);
}

TEST_P(BenchBatchMetricsTest, AllPartiallyFailedBatchesHaveZeroThroughput)
{
    state->adjustResult = [](TaskId, TaskResult& result) { PartiallyFailBatch(result); };
    CommandResult result;

    EXPECT_FALSE(Run(8, result).Ok());
    const auto& stats = result.benchMetrics;
    EXPECT_EQ(stats.errorCount, 4U);
    EXPECT_EQ(stats.completedOperations, 0U);
    EXPECT_EQ(stats.completedEntries, 0U);
    EXPECT_EQ(stats.completedBytes, 0U);
    EXPECT_EQ(stats.avgIops, 0.0);
    EXPECT_EQ(stats.avgBatchIops, 0.0);
    EXPECT_EQ(stats.avgBandwidthBytesPerSec, 0.0);
    EXPECT_EQ(stats.latency.avgUs, 0.0);
    ASSERT_FALSE(stats.realtimeSamples.empty());
    std::uint64_t windowErrors = 0;
    for (const auto& sample : stats.realtimeSamples) {
        windowErrors += sample.errorCount;
        EXPECT_EQ(sample.iops, 0.0);
        EXPECT_EQ(sample.bandwidthBytesPerSec, 0.0);
        EXPECT_EQ(sample.avgLatencyUs, 0.0);
    }
    EXPECT_EQ(windowErrors, 4U);
    EXPECT_EQ(counters->retrieve.updates, 0U);
    EXPECT_EQ(counters->store.updates, 0U);
}

TEST_P(BenchBatchMetricsTest, CreditsOkWithAbsentStatusesButRejectsFailedOrIncompleteStatuses)
{
    state->adjustResult = [](TaskId id, TaskResult& result) {
        if (id == 1) {
            result.entryStatus.back() = kv::Status::Error(StatusCode::IO_ERROR, "failed entry");
        } else if (id == 2) {
            result.entryStatus.pop_back();
        } else {
            result.entryStatus.clear();
        }
    };
    CommandResult result;

    EXPECT_FALSE(Run(6, result).Ok());
    EXPECT_EQ(result.taskResult.status.code, StatusCode::PARTIAL_FAILED);
    EXPECT_FALSE(result.taskResult.entryStatus.empty());
    EXPECT_EQ(result.benchMetrics.completedOperations, 1U);
    EXPECT_EQ(result.benchMetrics.completedEntries, 2U);
    EXPECT_EQ(result.benchMetrics.completedBytes, 2 * config.bench.ioSize);
    EXPECT_EQ(result.benchMetrics.errorCount, 2U);
    std::uint64_t windowErrors = 0;
    for (const auto& sample : result.benchMetrics.realtimeSamples) {
        windowErrors += sample.errorCount;
    }
    EXPECT_EQ(windowErrors, 2U);
    EXPECT_EQ(counters->retrieve.updates, 0U);
    EXPECT_EQ(counters->store.bytes, 2 * config.bench.ioSize);
    EXPECT_EQ(counters->store.updates, 1U);
}

INSTANTIATE_TEST_SUITE_P(SyncAndAsync, BenchBatchMetricsTest, testing::Values("sync", "async"));
}  // namespace
}  // namespace kv::bench
