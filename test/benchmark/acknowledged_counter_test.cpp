/*
 * Copyright 2026 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// the corresponding header
#include "dbgroup/benchmark/acknowledged_counter.hpp"

// C++ standard libraries
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/constants.hpp"

namespace dbgroup::benchmark::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of initially existing records.
constexpr uint64_t kInitCount = 1'000;

/// @brief The number of IDs to be issued in single-thread tests.
constexpr uint64_t kIDNum = 1'000;

/// @brief The block size for testing.
constexpr uint64_t kBlockSize = 16;

/// @brief The number of IDs to be issued by each thread in multi-thread tests.
constexpr uint64_t kIDNumPerThread = 100'000;

/// @brief The number of threads for multi-thread tests.
constexpr size_t kTestThreadNum = (kThreadNum > 4) ? kThreadNum : 4;

/// @brief A short interval for synchronizing counts in tests.
constexpr std::chrono::microseconds kShortInterval{100};

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Issue and acknowledge a given number of IDs.
 *
 * @return The issued IDs.
 */
auto
IssueAndAcknowledge(  //
    AcknowledgedCounter& counter,
    const size_t thread_id,
    const uint64_t n)  //
    -> std::vector<uint64_t>
{
  std::vector<uint64_t> ids{};
  for (uint64_t i = 0; i < n; ++i) {
    const auto id = counter.Issue(thread_id);
    if (!id.has_value()) break;
    counter.Acknowledge(thread_id, *id);
    ids.emplace_back(*id);
  }
  return ids;
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(AcknowledgedCounterTest, InvalidArgumentsThrowExceptions)
{
  EXPECT_THROW((AcknowledgedCounter{1, 0, 1}), std::runtime_error);
  EXPECT_THROW((AcknowledgedCounter{0, 1, 0}), std::runtime_error);
  EXPECT_THROW((AcknowledgedCounter{0, 1, 1, 0}), std::runtime_error);
}

TEST(AcknowledgedCounterTest, InitialCountIsReturnedWithoutIssuing)
{
  AcknowledgedCounter counter{kInitCount, kInitCount + kIDNum, 1};
  EXPECT_EQ(counter.GetCount(), kInitCount);
  EXPECT_EQ(counter.GetCount(0), kInitCount);
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount);
}

TEST(AcknowledgedCounterTest, SingleThreadIssuesSequentialIDs)
{
  AcknowledgedCounter counter{kInitCount, kInitCount + kIDNum, 1, kBlockSize};
  const auto ids = IssueAndAcknowledge(counter, 0, kIDNum);
  ASSERT_EQ(ids.size(), kIDNum);
  for (uint64_t i = 0; i < kIDNum; ++i) {
    EXPECT_EQ(ids[i], kInitCount + i);
  }
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount + kIDNum);
}

TEST(AcknowledgedCounterTest, UnacknowledgedIDsBlockCount)
{
  AcknowledgedCounter counter{kInitCount, kInitCount + kIDNum, 2, kBlockSize};

  // thread 0 reserves the first block and keeps an issued ID
  const auto issued = counter.Issue(0);
  ASSERT_TRUE(issued.has_value());
  const auto first = issued.value_or(0);
  EXPECT_EQ(first, kInitCount);

  // thread 1 acknowledges IDs in the following blocks
  const auto ids = IssueAndAcknowledge(counter, 1, kBlockSize);
  ASSERT_EQ(ids.size(), kBlockSize);
  EXPECT_EQ(ids.front(), kInitCount + kBlockSize);
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount);

  // acknowledging the first ID advances the count to the rest of the block
  counter.Acknowledge(0, first);
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount + 1);

  // finishing the first block releases the following ones
  IssueAndAcknowledge(counter, 0, kBlockSize - 1);
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount + (2 * kBlockSize));
}

TEST(AcknowledgedCounterTest, IssuingStopsAtMaxCount)
{
  constexpr uint64_t kN = kBlockSize * 2 + 1;  // the last block is partial
  AcknowledgedCounter counter{kInitCount, kInitCount + kN, 2, kBlockSize};
  const auto ids0 = IssueAndAcknowledge(counter, 0, kN);
  const auto ids1 = IssueAndAcknowledge(counter, 1, kN);
  EXPECT_EQ(ids0.size() + ids1.size(), kN);
  EXPECT_FALSE(counter.Issue(0).has_value());
  EXPECT_FALSE(counter.Issue(1).has_value());
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kInitCount + kN);
}

TEST(AcknowledgedCounterTest, ThreadLocalCountsAreRefreshedLazily)
{
  AcknowledgedCounter counter{kInitCount, kInitCount + kIDNum, 1, kBlockSize, kShortInterval};
  EXPECT_EQ(counter.GetCount(0), kInitCount);
  IssueAndAcknowledge(counter, 0, kIDNum);

  // a thread-local count is refreshed after the interval
  auto count = counter.GetCount(0);
  for (size_t i = 0; count != kInitCount + kIDNum && i < 1'000'000; ++i) {
    std::this_thread::sleep_for(kShortInterval);
    count = counter.GetCount(0);
  }
  EXPECT_EQ(count, kInitCount + kIDNum);
  EXPECT_EQ(counter.GetCount(), kInitCount + kIDNum);
}

TEST(AcknowledgedCounterTest, ConcurrentCountsNeverExceedAcknowledgedIDs)
{
  constexpr uint64_t kMaxCount = kInitCount + (kIDNumPerThread * kTestThreadNum);
  AcknowledgedCounter counter{kInitCount, kMaxCount, kTestThreadNum, kBlockSize, kShortInterval};
  auto acked = std::make_unique<std::atomic<uint32_t>[]>(kMaxCount);
  for (uint64_t i = 0; i < kInitCount; ++i) {
    acked[i].store(1, kRelaxed);
  }

  std::atomic_size_t errors{0};
  auto worker = [&](const size_t thread_id) {
    uint64_t checked = 0;  // IDs in [0, checked) have been verified
    for (uint64_t i = 0; i < kIDNumPerThread; ++i) {
      // every count must cover only acknowledged IDs
      const auto count = counter.GetCount(thread_id);
      for (; checked < count; ++checked) {
        errors += acked[checked].load(kAcquire) != 1;
      }

      const auto id = counter.Issue(thread_id);
      if (!id.has_value()) {
        ++errors;  // the maximum count suffices for all the threads
        break;
      }
      errors += acked[*id].fetch_add(1, kRelease) != 0;  // each ID is issued once
      counter.Acknowledge(thread_id, *id);
    }
  };

  std::vector<std::thread> threads{};
  for (size_t i = 0; i < kTestThreadNum; ++i) {
    threads.emplace_back(worker, i);
  }
  for (auto& t : threads) {
    t.join();
  }

  EXPECT_EQ(errors.load(), 0);
  counter.Synchronize();
  EXPECT_EQ(counter.GetCount(), kMaxCount);
}

}  // namespace dbgroup::benchmark::test
