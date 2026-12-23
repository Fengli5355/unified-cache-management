// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#include "bench_runner.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <numeric>
#include <sstream>
#include "buffer_allocator.h"
#include "key_value_generator.h"
#include "kv_metrics/metrics.h"
#include "kv_test_config_helpers.h"
#include "payload_buffer_runtime.h"

namespace kv::bench {

std::string FormatMiBPerSec(double bytesPerSec)
{
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(2) << (bytesPerSec / (1024.0 * 1024.0));
    return stream.str();
}

namespace {

constexpr int kExitInvalidArgument = 1;
constexpr int kExitAsuStatusBase = 100;
constexpr std::uint64_t kSyncMaxInflight = 128;
constexpr auto kCompletionPollPeriod = std::chrono::nanoseconds(10'000);
constexpr std::size_t kChecksPerPollPeriod = 16;
using Clock = std::chrono::steady_clock;

void RelaxProcessor()
{
#if defined(__aarch64__)
    asm volatile("yield");
#elif defined(__i386__) || defined(__x86_64__)
    __builtin_ia32_pause();
#else
    std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

template <typename Duration>
Clock::time_point DeadlineAfter(Clock::time_point start, std::uint64_t count)
{
    const auto room = std::chrono::duration_cast<Duration>(Clock::time_point::max() - start);
    if (count > static_cast<std::uint64_t>(room.count())) { return Clock::time_point::max(); }
    return start + Duration(count);
}

struct PendingOperation {
    kv::TaskId taskId;
    Clock::time_point startedAt;
    Clock::time_point deadline;
    std::size_t entryCount;
    bool isRead;
};

// Pending slots stay in deadline order. The last checked slot also serves as
// the predecessor when a round-robin check removes a slot other than the head.
class BenchSlots {
public:
    explicit BenchSlots(std::size_t count) : nodes_(count), free_(count), freeCount_(count)
    {
        std::iota(free_.begin(), free_.end(), std::size_t{0});
    }

    bool HasFreeSlot() const { return freeCount_ != 0; }
    std::size_t FreeSlot() const { return free_[freeHead_]; }
    std::size_t PendingCount() const { return nodes_.size() - freeCount_; }

    Clock::time_point NextDeadline() const
    {
        return head_ == kNone ? Clock::time_point::max() : nodes_[head_].operation.deadline;
    }

    void AddPending(const PendingOperation& operation)
    {
        const auto slot = FreeSlot();
        PopFreeSlot();
        nodes_[slot] = {operation, kNone};
        if (tail_ != kNone) {
            nodes_[tail_].next = slot;
        } else {
            head_ = slot;
        }
        tail_ = slot;
    }

    void RecycleFreeSlot()
    {
        const auto slot = FreeSlot();
        PopFreeSlot();
        PushFreeSlot(slot);
    }

    std::size_t PollSlot(bool oldestDue)
    {
        // New appends belong to the next round, even if every submit is overdue.
        if (roundTail_ == kNone) { roundTail_ = tail_; }
        if (oldestDue || lastChecked_ == kNone) { return head_; }
        return nodes_[lastChecked_].next;
    }

    const PendingOperation& Operation(std::size_t slot) const { return nodes_[slot].operation; }

    void FinishPoll(std::size_t slot, bool finished)
    {
        if (!finished) {
            lastChecked_ = slot;
        } else {
            const auto next = nodes_[slot].next;
            if (slot == head_) {
                head_ = next;
                if (head_ == kNone) { tail_ = kNone; }
                if (lastChecked_ == slot) { lastChecked_ = kNone; }
            } else {
                nodes_[lastChecked_].next = next;
                if (tail_ == slot) { tail_ = lastChecked_; }
            }
            PushFreeSlot(slot);
        }
        if (slot == roundTail_) {
            roundTail_ = kNone;
            lastChecked_ = kNone;
        }
    }

private:
    static constexpr auto kNone = std::numeric_limits<std::size_t>::max();

    struct Node {
        PendingOperation operation;
        std::size_t next;
    };

    void PopFreeSlot()
    {
        freeHead_ = (freeHead_ + 1) % free_.size();
        --freeCount_;
    }

    void PushFreeSlot(std::size_t slot)
    {
        free_[(freeHead_ + freeCount_) % free_.size()] = slot;
        ++freeCount_;
    }

    std::vector<Node> nodes_;
    std::vector<std::size_t> free_;
    std::size_t freeCount_;
    std::size_t freeHead_{0};
    std::size_t head_{kNone};
    std::size_t tail_{kNone};
    std::size_t lastChecked_{kNone};
    std::size_t roundTail_{kNone};
};

struct BenchBufferSlot {
    BufferSet buffers;
};

struct OperationOutcome {
    Status status;
    double latencyUs{0.0};
    std::size_t successfulEntries{0};
    bool isRead{false};
    kv::TaskResult taskResult;
};

using BenchBufferPool = std::vector<BenchBufferSlot>;

std::uint64_t BenchEntryCount(const BenchConfig& bench, BenchOpType op)
{
    if (op == BenchOpType::BATCH_STORE || op == BenchOpType::BATCH_RETRIEVE ||
        op == BenchOpType::MIX) {
        return std::max<std::uint32_t>(bench.batchSize, 1);
    }
    return 1;
}

double PercentileUs(const std::vector<double>& sortedLatenciesUs, double percentile)
{
    if (sortedLatenciesUs.empty()) { return 0.0; }
    const double rank =
        std::ceil((percentile / 100.0) * static_cast<double>(sortedLatenciesUs.size()));
    const auto index = static_cast<std::size_t>(
        std::min<double>(std::max<double>(rank, 1.0), sortedLatenciesUs.size()) - 1.0);
    return sortedLatenciesUs[index];
}

BenchLatencyStats BuildLatencyStats(const std::vector<double>& latenciesUs)
{
    BenchLatencyStats stats;
    if (latenciesUs.empty()) { return stats; }

    auto sortedLatenciesUs = latenciesUs;
    std::sort(sortedLatenciesUs.begin(), sortedLatenciesUs.end());
    stats.minUs = sortedLatenciesUs.front();
    stats.maxUs = sortedLatenciesUs.back();
    stats.avgUs = std::accumulate(sortedLatenciesUs.begin(), sortedLatenciesUs.end(), 0.0) /
                  static_cast<double>(sortedLatenciesUs.size());
    stats.p99_9Us = PercentileUs(sortedLatenciesUs, 99.9);
    stats.p99_99Us = PercentileUs(sortedLatenciesUs, 99.99);
    stats.p99_999Us = PercentileUs(sortedLatenciesUs, 99.999);
    return stats;
}

std::string FormatUs(double latencyUs)
{
    std::ostringstream stream;
    stream << std::fixed << std::setprecision(1) << latencyUs;
    return stream.str();
}

void PrintProgressSample(const BenchRealtimeSample& sample, std::uint64_t operationsPerSec)
{
    std::cout << '[' << sample.timestampSec << "s] ops=" << operationsPerSec
              << " entries/s=" << static_cast<std::uint64_t>(sample.iops)
              << " bw=" << FormatMiBPerSec(sample.bandwidthBytesPerSec)
              << "MiB/s avg=" << FormatUs(sample.avgLatencyUs) << "us"
              << " err=" << sample.errorCount << '\n';
}

Status CheckBenchMemoryLimit(std::uint64_t entryCount, std::uint64_t ioSize,
                             std::uint64_t memoryMaxBytes)
{
    if (memoryMaxBytes == 0) {
        return Status::Error(kExitInvalidArgument,
                             "limits.memory_max_bytes must be greater than zero");
    }
    if (entryCount == 0 || ioSize == 0) { return Status::Success(); }
    if (entryCount > std::numeric_limits<std::uint64_t>::max() / ioSize) {
        return Status::Error(kExitInvalidArgument, "bench buffer pool bytes overflow uint64");
    }

    const auto requiredBytes = entryCount * ioSize;
    if (requiredBytes > memoryMaxBytes) {
        return Status::Error(kExitInvalidArgument,
                             "bench buffer pool bytes exceed limits.memory_max_bytes: required=" +
                                 std::to_string(requiredBytes) +
                                 ", limit=" + std::to_string(memoryMaxBytes));
    }
    return Status::Success();
}

Status ValidateBenchBufferConfig(const BenchConfig& bench, std::uint64_t poolEntryCount,
                                 std::uint64_t memoryMaxBytes)
{
    if (bench.ioSize == 0) {
        return Status::Error(kExitInvalidArgument, "bench io_size must be greater than zero");
    }
    if (poolEntryCount > static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max())) {
        return Status::Error(kExitInvalidArgument,
                             "bench buffer pool entry count exceeds addressable memory");
    }
    if (bench.ioSize > static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max())) {
        return Status::Error(kExitInvalidArgument, "bench io_size exceeds addressable memory");
    }

    return CheckBenchMemoryLimit(poolEntryCount, bench.ioSize, memoryMaxBytes);
}

void FillStoreValue(std::vector<std::uint8_t>& value, std::uint64_t valueIndex, std::uint64_t seed)
{
    for (std::size_t byteIndex = 0; byteIndex < value.size(); ++byteIndex) {
        value[byteIndex] = static_cast<std::uint8_t>((valueIndex + byteIndex + seed) & 0xFF);
    }
}

Status SyncBenchDeviceBuffers(const KvTestConfig& config, BenchBufferSlot& slot,
                              std::size_t entryCount)
{
    auto status = MaybeSetUpPayloadThread(config);
    if (!status.Ok()) { return status; }

    auto& buffers = slot.buffers;
    if (buffers.ownedBuffers.size() < entryCount || buffers.deviceBuffers.empty() ||
        buffers.deviceBufferOffsets.size() < entryCount) {
        return Status::Error(kExitInvalidArgument, "device payload bench buffer count mismatch");
    }
    const auto baseAddr = reinterpret_cast<std::uintptr_t>(buffers.deviceBuffers.front().get());
    for (std::size_t index = 0; index < entryCount; ++index) {
        status = CopyHostToDevice(buffers.ownedBuffers[index],
                                  baseAddr + buffers.deviceBufferOffsets[index],
                                  "bench index=" + std::to_string(index));
        if (!status.Ok()) { return status; }
    }
    return Status::Success();
}

Status BuildBenchBufferPool(const KvTestConfig& config, bool useDeviceBuffers,
                            std::uint64_t entryCountPerOperation, std::size_t slotCount,
                            BenchBufferPool& pool)
{
    const auto& bench = config.bench;
    const auto allocationPolicy = AllocationPolicyForConfig(config);
    if (useDeviceBuffers) {
        auto status = MaybeSetUpPayloadThread(config);
        if (!status.Ok()) { return status; }
    }

    pool.resize(slotCount);
    for (std::size_t slotIndex = 0; slotIndex < pool.size(); ++slotIndex) {
        auto& buffers = pool[slotIndex].buffers;
        buffers.ownedBuffers.reserve(static_cast<std::size_t>(entryCountPerOperation));
        buffers.deviceBufferOffsets.reserve(static_cast<std::size_t>(entryCountPerOperation));
        std::size_t deviceBufferSize = 0;
        for (std::uint64_t index = 0; index < entryCountPerOperation; ++index) {
            auto& value = buffers.ownedBuffers.emplace_back(static_cast<std::size_t>(bench.ioSize));
            FillStoreValue(value, slotIndex * entryCountPerOperation + index, config.bench.seed);
            if (useDeviceBuffers) {
                const auto offset = AlignUp(deviceBufferSize, DeviceBufferAlignment());
                if (offset < deviceBufferSize ||
                    value.size() > std::numeric_limits<std::size_t>::max() - offset) {
                    return Status::Error(kExitInvalidArgument,
                                         "device payload bench buffer size overflow");
                }
                buffers.deviceBufferOffsets.emplace_back(offset);
                deviceBufferSize = offset + value.size();
            }
        }
        if (useDeviceBuffers) {
            const auto registerAlignment = DeviceAllocationAlignment(allocationPolicy);
            const auto registerSize = AlignUp(deviceBufferSize, registerAlignment);
            if (registerSize < deviceBufferSize) {
                return Status::Error(kExitInvalidArgument,
                                     "device payload bench register size overflow");
            }
            std::shared_ptr<void> deviceBuffer;
            auto status = AllocateDeviceBuffer(registerSize, allocationPolicy, deviceBuffer);
            if (!status.Ok()) { return status; }
            buffers.deviceBuffers.emplace_back(std::move(deviceBuffer));
        }
    }
    return Status::Success();
}

Status SyncStoreBenchDeviceBuffers(const KvTestConfig& config, BenchBufferPool& pool,
                                   std::size_t entryCount)
{
    for (auto& slot : pool) {
        auto status = SyncBenchDeviceBuffers(config, slot, entryCount);
        if (!status.Ok()) { return status; }
    }
    return Status::Success();
}

bool IsBenchReadOperation(BenchOpType op, std::uint64_t operationIndex, const BenchConfig& bench)
{
    if (op == BenchOpType::RETRIEVE || op == BenchOpType::BATCH_RETRIEVE) { return true; }
    if (op == BenchOpType::STORE || op == BenchOpType::BATCH_STORE) { return false; }

    const auto ratioTotal = bench.readRatio + bench.writeRatio;
    if (ratioTotal == 0) { return true; }
    return operationIndex % ratioTotal < bench.readRatio;
}

void PrepareBenchBuffers(BenchBufferSlot& slot, std::size_t entryCount, bool useDeviceBuffers,
                         DeviceAllocationPolicy allocationPolicy, std::int32_t logicalDeviceId)
{
    auto& buffers = slot.buffers;
    buffers.regions.clear();
    buffers.entries.clear();
    buffers.entryRegionIndexes.clear();
    buffers.entries.reserve(entryCount);
    if (useDeviceBuffers) {
        const auto baseAddr =
            buffers.deviceBuffers.empty()
                ? 0
                : reinterpret_cast<std::uintptr_t>(buffers.deviceBuffers.front().get());
        const auto dataSize = buffers.ownedBuffers.empty() ? 0
                                                           : buffers.deviceBufferOffsets.back() +
                                                                 buffers.ownedBuffers.back().size();
        const auto regionAlignment = DeviceAllocationAlignment(allocationPolicy);
        const auto regionSize = AlignUp(dataSize, regionAlignment);
        buffers.regions.emplace_back(MakeDeviceRegion(baseAddr, regionSize, logicalDeviceId));
        buffers.entryRegionIndexes.assign(entryCount, 0);
    } else {
        buffers.regions.reserve(entryCount);
    }

    for (std::size_t index = 0; index < entryCount; ++index) {
        const auto region =
            useDeviceBuffers
                ? MakeDeviceRegion(
                      reinterpret_cast<std::uintptr_t>(buffers.deviceBuffers.front().get()) +
                          buffers.deviceBufferOffsets[index],
                      buffers.ownedBuffers[index].size(), logicalDeviceId)
                : MakeHostRegion(buffers.ownedBuffers[index]);
        if (!useDeviceBuffers) { buffers.regions.emplace_back(region); }
        buffers.entries.emplace_back(MakeKvBuffer(kv::CacheKey{}, region));
    }
}

Status BindRegisteredBuffers(BufferSet& buffers)
{
    if (buffers.registeredRegions.size() < buffers.regions.size()) {
        return Status::Error(kExitInvalidArgument,
                             "registered buffer result count does not match region count");
    }
    for (std::size_t entryIndex = 0; entryIndex < buffers.entries.size(); ++entryIndex) {
        const auto regionIndex = buffers.entryRegionIndexes.empty()
                                     ? entryIndex
                                     : buffers.entryRegionIndexes[entryIndex];
        if (regionIndex >= buffers.registeredRegions.size()) {
            return Status::Error(kExitInvalidArgument,
                                 "registered buffer region index out of range");
        }
        buffers.entries[entryIndex].buffer.handle = buffers.registeredRegions[regionIndex].handle;
    }
    return Status::Success();
}

Status RegisterBenchBuffers(KvClientRunner& clientRunner, BenchBufferPool& pool,
                            std::size_t entryCountPerOperation,
                            bool useDeviceBuffers, DeviceAllocationPolicy allocationPolicy,
                            std::int32_t logicalDeviceId)
{
    for (auto& slot : pool) {
        // Registration uses only regions and handles. Generate keys at submission time.
        PrepareBenchBuffers(slot, entryCountPerOperation, useDeviceBuffers, allocationPolicy,
                            logicalDeviceId);
        auto status = clientRunner.RegisterBuffers(slot.buffers);
        if (!status.Ok()) { return status; }
    }
    return Status::Success();
}

Status UnregisterBenchBuffers(KvClientRunner& clientRunner, BenchBufferPool& pool)
{
    Status finalStatus = Status::Success();
    for (auto& slot : pool) {
        auto& buffers = slot.buffers;
        if (buffers.registeredRegions.empty()) { continue; }
        auto status = clientRunner.UnregisterBuffers(buffers);
        if (finalStatus.Ok() && !status.Ok()) { finalStatus = status; }
        buffers.registeredRegions.clear();
    }
    return finalStatus;
}

Status PrepareBenchOperation(const KvTestConfig& config, BenchBufferSlot& slot,
                             std::uint64_t begin, std::uint64_t cycleKeyCount, std::size_t entryCount,
                             const std::string& keyPrefix, bool useDeviceBuffers, bool isRead)
{
    const auto allocationPolicy = AllocationPolicyForConfig(config);
    const auto logicalDeviceId = ResolvePayloadDeviceId(config);
    PrepareBenchBuffers(slot, entryCount, useDeviceBuffers, allocationPolicy, logicalDeviceId);
    auto& buffers = slot.buffers;
    auto keyIndex = begin;
    for (auto& entry : buffers.entries) {
        auto status = StringToCacheKey(keyPrefix + std::to_string(keyIndex), "bench generated",
                                       entry.key);
        if (!status.Ok()) { return status; }
        if (++keyIndex == cycleKeyCount) { keyIndex = 0; }
    }

    if (useDeviceBuffers && !isRead && config.bench.op == BenchOpType::MIX) {
        auto status = SyncBenchDeviceBuffers(config, slot, entryCount);
        if (!status.Ok()) { return status; }
    }

    return BindRegisteredBuffers(buffers);
}

OperationOutcome WaitBenchOperation(const KvTestConfig& config, KvClientRunner& clientRunner,
                                    kv::TaskId taskId,
                                    std::chrono::steady_clock::time_point operationStart,
                                    std::size_t entryCount, bool isRead,
                                    std::uint64_t waitTimeoutMs = 0)
{
    CommandResult operationResult;
    auto opStatus =
        clientRunner.Wait(taskId, waitTimeoutMs == 0 ? config.asuClientConfig.defaultWaitTimeoutMs
                                                   : waitTimeoutMs, operationResult);
    const auto operationEnd = std::chrono::steady_clock::now();

    OperationOutcome outcome;
    outcome.status = opStatus;
    outcome.taskResult = std::move(operationResult.taskResult);
    outcome.latencyUs =
        std::chrono::duration<double, std::micro>(operationEnd - operationStart).count();
    const auto& entryStatuses = outcome.taskResult.entryStatus;
    // A timeout may carry an incomplete snapshot with entries still marked OK.
    if (opStatus.Ok() && entryStatuses.empty()) {
        outcome.successfulEntries = entryCount;
    } else if ((opStatus.Ok() || outcome.taskResult.status.code == kv::StatusCode::PARTIAL_FAILED) &&
               entryStatuses.size() == entryCount) {
        outcome.successfulEntries = std::count_if(
            entryStatuses.begin(), entryStatuses.end(),
            [](const kv::Status& entryStatus) { return entryStatus.ok(); });
    }
    outcome.isRead = isRead;
    return outcome;
}

}  // namespace

Status BenchRunner::Run(const CommandOptions& options, const KvTestConfig& config,
                        KvClientRunner& clientRunner, CommandResult& result) const
{
    const auto& bench = config.bench;
    if (bench.op == BenchOpType::UNKNOWN) {
        return Status::Error(kExitInvalidArgument, "bench op is required");
    }
    if (bench.concurrency == 0) {
        return Status::Error(kExitInvalidArgument, "bench concurrency must be greater than zero");
    }
    if (bench.ioIntervalUs == 0) {
        return Status::Error(kExitInvalidArgument,
                             "bench io_interval_us must be greater than zero");
    }
    if (bench.ioIntervalUs >
        static_cast<std::uint64_t>(std::numeric_limits<std::chrono::microseconds::rep>::max())) {
        return Status::Error(kExitInvalidArgument, "bench io_interval_us exceeds supported range");
    }
    if (bench.durationSec == 0 && bench.ioCount == 0) {
        return Status::Error(kExitInvalidArgument,
                             "bench duration or IO count must be greater than zero");
    }
    if (bench.op == BenchOpType::MIX && bench.readRatio + bench.writeRatio == 0) {
        return Status::Error(kExitInvalidArgument,
                             "bench mix requires read_ratio or write_ratio greater than zero");
    }
    if (bench.readRatio > 100 || bench.writeRatio > 100) {
        return Status::Error(kExitInvalidArgument,
                             "bench read_ratio and write_ratio must be in range 0..100");
    }
    if (bench.op == BenchOpType::MIX && bench.readRatio + bench.writeRatio != 100) {
        return Status::Error(kExitInvalidArgument,
                             "bench mix read_ratio and write_ratio must sum to 100");
    }

    const auto entryCountPerOperation = BenchEntryCount(bench, bench.op);
    if (bench.executionMode != "sync" && bench.executionMode != "async") {
        return Status::Error(kExitInvalidArgument, "bench execution_mode must be sync or async");
    }
    if (bench.keyMode != "cycle" && bench.keyMode != "unique") {
        return Status::Error(kExitInvalidArgument, "bench key_mode must be cycle or unique");
    }
    const auto timeoutMs = config.asuClientConfig.defaultWaitTimeoutMs;
    if (timeoutMs == 0 || timeoutMs > static_cast<std::uint64_t>(
            std::numeric_limits<std::chrono::microseconds::rep>::max()) / 1000) {
        return Status::Error(kExitInvalidArgument, "bench timeout must be positive and representable");
    }
    const auto timeoutUs = timeoutMs * 1000;
    auto slotCount = kSyncMaxInflight;
    if (bench.executionMode == "async") {
        const auto baseSlots = timeoutUs / bench.ioIntervalUs + (timeoutUs % bench.ioIntervalUs != 0);
        slotCount = baseSlots + baseSlots / 10 + (baseSlots % 10 != 0);
    } else if (bench.ioCount != 0 && bench.warmupSec == 0) {
        const auto requestCount = bench.ioCount / entryCountPerOperation +
                                  (bench.ioCount % entryCountPerOperation != 0);
        slotCount = std::min(slotCount, requestCount);
    }
    if (slotCount > std::numeric_limits<std::uint32_t>::max() ||
        entryCountPerOperation > std::numeric_limits<std::uint64_t>::max() / slotCount) {
        return Status::Error(kExitInvalidArgument, "bench in-flight buffer count exceeds supported range");
    }
    const auto poolEntryCount = entryCountPerOperation * slotCount;
    const bool uniqueKeys = bench.keyMode == "unique";
    const auto cycleKeyCount = uniqueKeys ? 0
        : (bench.cycleKeyCount == 0 ? entryCountPerOperation * 16 : bench.cycleKeyCount);

    auto status = ValidateBenchBufferConfig(bench, poolEntryCount, config.memoryMaxBytes);
    if (!status.Ok()) { return status; }
    if (bench.ioCount != 0 &&
        bench.ioCount > std::numeric_limits<std::uint64_t>::max() / bench.ioSize) {
        return Status::Error(kExitInvalidArgument, "bench total IO bytes overflow uint64");
    }

    const std::string keyPrefix = bench.keyPrefix.empty() ? "b" : bench.keyPrefix;
    const bool useDeviceBuffers = UsesDevicePayloadBuffers(config);
    const auto allocationPolicy = AllocationPolicyForConfig(config);
    const auto logicalDeviceId = ResolvePayloadDeviceId(config);
    BenchBufferPool bufferPool;
    status = BuildBenchBufferPool(config, useDeviceBuffers, entryCountPerOperation,
                                  static_cast<std::size_t>(slotCount), bufferPool);
    if (!status.Ok()) { return status; }
    if (useDeviceBuffers &&
        (bench.op == BenchOpType::STORE || bench.op == BenchOpType::BATCH_STORE)) {
        status = SyncStoreBenchDeviceBuffers(config, bufferPool,
                                             static_cast<std::size_t>(entryCountPerOperation));
        if (!status.Ok()) { return status; }
    }
    status = RegisterBenchBuffers(clientRunner, bufferPool,
                                  static_cast<std::size_t>(entryCountPerOperation), useDeviceBuffers,
                                  allocationPolicy, logicalDeviceId);
    if (!status.Ok()) {
        (void)UnregisterBenchBuffers(clientRunner, bufferPool);
        return status;
    }

    std::vector<double> measuredLatenciesUs;
    std::uint64_t operationIndex = 0;
    std::uint64_t nextKey = 0;
    result = CommandResult{};
    result.benchMetrics.op = bench.op;
    result.benchMetrics.valueSize = bench.ioSize;
    result.benchMetrics.batchSize = static_cast<std::uint32_t>(entryCountPerOperation);
    result.benchMetrics.concurrency = static_cast<std::uint32_t>(bufferPool.size());
    result.benchMetrics.warmupSec = bench.warmupSec;
    result.benchMetrics.durationSec = bench.durationSec;

    auto runPhase = [&](std::uint64_t durationSec, std::uint64_t ioCount,
                        bool collectStats) -> Status {
        BenchSlots slots(bufferPool.size());
        Status phaseStatus = Status::Success();
        const auto phaseStart = Clock::now();
        const auto phaseEnd = ioCount == 0 ? DeadlineAfter<std::chrono::seconds>(phaseStart, durationSec)
                                           : Clock::time_point::max();
        auto nextSubmit = phaseStart;
        auto nextPoll = phaseStart;
        Clock::time_point firstSubmit;
        Clock::time_point lastSubmit;
        std::uint64_t submitCount = 0;
        std::uint64_t scheduledEntryCount = 0;
        std::uint64_t windowOperationCount = 0;
        std::uint64_t windowEntryCount = 0;
        std::uint64_t windowBytes = 0;
        std::uint64_t windowErrors = 0;
        double windowLatencyUs = 0.0;
        std::uint64_t currentSecond = 1;
        auto windowStartedAt = phaseStart;

        auto emitProgressSample = [&](std::uint64_t operationsPerSec) {
            BenchRealtimeSample sample;
            sample.timestampSec = currentSecond;
            sample.op = bench.op;
            const auto sampleAt = Clock::now();
            const double windowSeconds =
                std::chrono::duration<double>(sampleAt - windowStartedAt).count();
            sample.bandwidthBytesPerSec = windowSeconds > 0.0 ? windowBytes / windowSeconds : 0.0;
            sample.iops = windowSeconds > 0.0 ? windowEntryCount / windowSeconds : 0.0;
            sample.avgLatencyUs = windowOperationCount == 0
                                      ? 0.0
                                      : windowLatencyUs / static_cast<double>(windowOperationCount);
            sample.errorCount = windowErrors;
            result.benchMetrics.realtimeSamples.emplace_back(sample);
            if (options.progress) {
                PrintProgressSample(
                    sample, windowSeconds > 0.0
                                ? static_cast<std::uint64_t>(operationsPerSec / windowSeconds)
                                : 0);
            }
            windowStartedAt = sampleAt;
        };

        auto advanceProgressWindow = [&]() {
            const auto elapsedSec =
                std::chrono::duration_cast<std::chrono::seconds>(Clock::now() - phaseStart)
                    .count() +
                1;
            if (static_cast<std::uint64_t>(elapsedSec) != currentSecond) {
                emitProgressSample(windowOperationCount);
                currentSecond = static_cast<std::uint64_t>(elapsedSec);
                windowOperationCount = 0;
                windowEntryCount = 0;
                windowBytes = 0;
                windowErrors = 0;
                windowLatencyUs = 0.0;
            }
        };

        auto recordOutcome = [&](const OperationOutcome& outcome) {
            if (!collectStats) { return; }
            const auto bytes = outcome.successfulEntries * bench.ioSize;
            result.benchMetrics.completedEntries += outcome.successfulEntries;
            result.benchMetrics.completedBytes += bytes;
            windowEntryCount += outcome.successfulEntries;
            windowBytes += bytes;
            if (bytes != 0) {
                metrics::UpdateStats(outcome.isRead ? KV_METRIC("kv_test_bench_retrieve_bytes_total")
                                                    : KV_METRIC("kv_test_bench_store_bytes_total"),
                                     static_cast<double>(bytes));
            }
            if (!outcome.status.Ok()) {
                ++result.benchMetrics.errorCount;
                ++windowErrors;
            } else {
                measuredLatenciesUs.push_back(outcome.latencyUs);
                ++result.benchMetrics.completedOperations;
                ++windowOperationCount;
                windowLatencyUs += outcome.latencyUs;
            }
            advanceProgressWindow();
        };

        bool stopSubmitting = false;
        auto shouldContinue = [&](Clock::time_point now) {
            return !stopSubmitting && now < phaseEnd &&
                   (ioCount == 0 || scheduledEntryCount < ioCount);
        };

        const auto finish = [&](const PendingOperation& operation, bool expired) {
            // Expired requests are consumed once. The Client/Server timeout contract
            // permits immediate slot reuse; never poll an expired task again.
            auto outcome = WaitBenchOperation(config, clientRunner, operation.taskId,
                operation.startedAt, operation.entryCount, operation.isRead, expired ? 1 : timeoutMs);
            if (expired) {
                outcome.successfulEntries = 0;
                outcome.taskResult.status = kv::Status::Error(kv::StatusCode::TIMEOUT,
                                                              "bench request deadline exceeded");
                outcome.taskResult.entryStatus.assign(operation.entryCount, outcome.taskResult.status);
                outcome.status = Status::Error(kExitAsuStatusBase + static_cast<int>(kv::StatusCode::TIMEOUT),
                                               outcome.taskResult.status.message);
            }
            recordOutcome(outcome);
            if (!outcome.status.Ok()) {
                result.taskResult = outcome.taskResult;
                phaseStatus = outcome.status;
            }
        };

        std::size_t preparedEntries = 0;
        bool isRead = false;
        Status prepareStatus;
        auto now = phaseStart;
        while (true) {
            // Prepare one request in the pacing window. Its slot stays at the
            // front of the free queue even when other tasks complete.
            if (shouldContinue(now) && nextSubmit < phaseEnd &&
                slots.HasFreeSlot() && preparedEntries == 0) {
                const auto available = uniqueKeys
                    ? std::numeric_limits<std::uint64_t>::max() - nextKey : entryCountPerOperation;
                const auto remaining = ioCount == 0 ? entryCountPerOperation : ioCount - scheduledEntryCount;
                preparedEntries = static_cast<std::size_t>(
                    std::min({entryCountPerOperation, available, remaining}));
                if (preparedEntries == 0) {
                    phaseStatus = Status::Error(kExitInvalidArgument, "bench unique key range exhausted");
                    // Drain outstanding requests before releasing registered buffers.
                    stopSubmitting = true;
                } else {
                    isRead = IsBenchReadOperation(bench.op, operationIndex, bench);
                    prepareStatus = PrepareBenchOperation(config, bufferPool[slots.FreeSlot()],
                        nextKey, cycleKeyCount, preparedEntries, keyPrefix, useDeviceBuffers, isRead);
                    now = Clock::now();
                }
            }

            if (preparedEntries != 0 && now >= nextSubmit && shouldContinue(now)) {
                kv::TaskId taskId{kv::kInvalidTaskId};
                const auto submitMode = preparedEntries > 1 ? SubmitMode::ALL_ENTRIES_IN_ONE_CALL
                                                            : SubmitMode::SINGLE_ENTRY_PER_CALL;
                const auto& buffers = bufferPool[slots.FreeSlot()].buffers;
                const auto operationStart = Clock::now();
                if (operationStart >= phaseEnd) {
                    now = operationStart;
                    continue;
                }
                auto submitStatus = std::move(prepareStatus);
                if (submitStatus.Ok()) {
                    submitStatus = isRead ? clientRunner.RetrieveAsync(buffers, submitMode, taskId)
                                          : clientRunner.StoreAsync(buffers, submitMode, taskId);
                    if (collectStats) {
                        if (submitCount++ == 0) { firstSubmit = operationStart; }
                        lastSubmit = operationStart;
                    }
                }
                // Schedule from the actual start, so missed intervals never pile up.
                nextSubmit = DeadlineAfter<std::chrono::microseconds>(operationStart, bench.ioIntervalUs);
                ++operationIndex;
                if (ioCount != 0) { scheduledEntryCount += preparedEntries; }
                if (uniqueKeys) {
                    nextKey += preparedEntries;
                } else {
                    const auto step = preparedEntries % cycleKeyCount;
                    const auto untilWrap = cycleKeyCount - nextKey;
                    // Add only when the result stays below cycleKeyCount.
                    nextKey = step < untilWrap ? nextKey + step : step - untilWrap;
                }
                if (!submitStatus.Ok()) {
                    phaseStatus = submitStatus;
                    slots.RecycleFreeSlot();
                    if (collectStats) {
                        ++result.benchMetrics.errorCount;
                        ++windowErrors;
                        advanceProgressWindow();
                    }
                } else {
                    slots.AddPending({taskId, operationStart,
                        DeadlineAfter<std::chrono::microseconds>(operationStart, timeoutUs),
                        preparedEntries, isRead});
                }
                preparedEntries = 0;
                now = Clock::now();
                // A due submission goes first. Allow one poll afterward even
                // if submission itself took longer than the interval.
            }

            const auto pendingCount = slots.PendingCount();
            if (pendingCount != 0 && now >= nextPoll) {
                const auto slot = slots.PollSlot(now >= slots.NextDeadline());
                const auto& operation = slots.Operation(slot);
                const bool completed = clientRunner.Check(operation.taskId);
                const bool expired = !completed && now >= operation.deadline;
                if (completed || expired) {
                    finish(operation, expired);
                }
                slots.FinishPoll(slot, completed || expired);
                now = Clock::now();
                // Leave a gap between checks even if a stalled backend makes
                // Check or timeout cleanup take longer than the polling period.
                const auto checks = std::min(pendingCount, kChecksPerPollPeriod);
                nextPoll = now + kCompletionPollPeriod / static_cast<Clock::rep>(checks);
                continue;
            }

            auto wakeAt = pendingCount == 0 ? Clock::time_point::max() : nextPoll;
            if (shouldContinue(now)) {
                wakeAt = std::min(wakeAt, phaseEnd);
                if (slots.HasFreeSlot() && nextSubmit < phaseEnd) {
                    // Let the next iteration prepare before entering the spin.
                    if (preparedEntries == 0) { continue; }
                    wakeAt = std::min(wakeAt, nextSubmit);
                }
            } else if (pendingCount == 0) {
                break;
            }
            while (now < wakeAt) {
                RelaxProcessor();
                now = Clock::now();
            }
        }

        if (submitCount > 1) {
            result.benchMetrics.avgSubmitIntervalUs =
                std::chrono::duration<double, std::micro>(lastSubmit - firstSubmit).count() /
                static_cast<double>(submitCount - 1);
        }
        if (collectStats && (windowOperationCount != 0 || windowErrors != 0)) {
            emitProgressSample(windowOperationCount);
        }

        return phaseStatus;
    };

    if (bench.warmupSec != 0) {
        (void)runPhase(bench.warmupSec, 0, false);
    }

    const auto measureStart = Clock::now();
    status = runPhase(bench.durationSec, bench.ioCount, true);
    const auto measureEnd = Clock::now();
    auto cleanupStatus = UnregisterBenchBuffers(clientRunner, bufferPool);
    if (status.Ok() && !cleanupStatus.Ok()) { status = cleanupStatus; }

    result.benchMetrics.elapsedSec =
        std::chrono::duration<double>(measureEnd - measureStart).count();
    if (result.benchMetrics.elapsedSec > 0.0) {
        result.benchMetrics.avgBandwidthBytesPerSec =
            static_cast<double>(result.benchMetrics.completedBytes) /
            result.benchMetrics.elapsedSec;
        result.benchMetrics.avgIops = static_cast<double>(result.benchMetrics.completedEntries) /
                                      result.benchMetrics.elapsedSec;
        result.benchMetrics.avgBatchIops =
            static_cast<double>(result.benchMetrics.completedOperations) /
            result.benchMetrics.elapsedSec;
    }
    result.benchMetrics.latency = BuildLatencyStats(measuredLatenciesUs);
    if (status.Ok()) { result.taskResult = BuildEmptyTaskResult(); }
    result.status = status;
    return result.status;
}

}  // namespace kv::bench
