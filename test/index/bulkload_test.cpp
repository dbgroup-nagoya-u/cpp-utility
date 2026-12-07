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
#include "dbgroup/index/bulkload.hpp"

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/index/utility.hpp"

namespace dbgroup::index::bulkload::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of entries for testing.
constexpr size_t kEntryNum = 1E4;

/// @brief The number of tasks for testing.
constexpr size_t kTaskNum = 8;

/// @brief The length of fixed-length keys and payloads.
constexpr size_t kLen = sizeof(int64_t);

/// @brief The number of keys for testing.
constexpr size_t kKeyNum = 1E5;

/// @brief The maximum length of random keys.
constexpr size_t kMaxRandomKeyLen = 32;

/// @brief The number of the longest keys in one chunk.
constexpr size_t kLongKeysPerChunk = BinaryKeys::kChunkSize / BinaryKeys::kMaxKeyLen;

/// @brief The number of chunks for the longest keys.
constexpr size_t kLongKeyChunkNum = 4;

/*############################################################################*
 * Global type aliases
 *############################################################################*/

/// @brief An entry with a fixed-length key and payload.
using FixEntry = std::tuple<int64_t, uint64_t>;

/// @brief An entry with a variable-length key and its length.
using VarEntry = std::tuple<std::byte*, uint64_t, size_t>;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief A verifier that accepts any lengths.
 *
 */
constexpr auto kAcceptAll = [](size_t /*key_len*/, size_t /*pay_len*/) {};

/**
 * @param n The number of entries.
 * @return Sorted entries including negative keys.
 */
auto
MakeFixEntries(      //
    const size_t n)  //
    -> std::vector<FixEntry>
{
  std::vector<FixEntry> entries{};
  entries.reserve(n);
  const auto offset = static_cast<int64_t>(n / 2);
  for (size_t i = 0; i < n; ++i) {
    entries.emplace_back(static_cast<int64_t>(i) - offset, i);
  }
  return entries;
}

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

class BinaryKeysFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
  }

  void
  TearDown() override
  {
  }

  /*##########################################################################*
   * Utilities
   *##########################################################################*/

  /**
   * @brief Append random keys to a container and keep their copies.
   *
   * @param keys A target container.
   * @param key_num The number of keys.
   * @param max_len The maximum length of keys.
   */
  void
  AppendRandomKeys(  //
      BinaryKeys& keys,
      const size_t key_num,
      const size_t max_len)
  {
    std::mt19937_64 rand{kRandomSeed};  // NOLINT
    std::uniform_int_distribution<size_t> len_dist{0, max_len};
    std::uniform_int_distribution<uint32_t> byte_dist{0, 3};  // make shared prefixes
    for (size_t i = 0; i < key_num; ++i) {
      auto& key = expected_.emplace_back(len_dist(rand));
      for (auto& byte : key) {
        byte = static_cast<uint8_t>(byte_dist(rand));
      }
      keys.Append(key.data(), key.size());
    }
  }

  /**
   * @brief Append the longest keys to a container and keep their copies.
   *
   * @param keys A target container.
   * @param key_num The number of keys.
   */
  void
  AppendLongestKeys(  //
      BinaryKeys& keys,
      const size_t key_num)
  {
    for (size_t i = 0; i < key_num; ++i) {
      auto& key = expected_.emplace_back(BinaryKeys::kMaxKeyLen, static_cast<uint8_t>(i));
      keys.Append(key.data(), key.size());
    }
  }

  /**
   * @brief Verify that a container retains the expected keys.
   *
   * @param keys A target container.
   */
  void
  VerifyKeys(  //
      const BinaryKeys& keys) const
  {
    ASSERT_EQ(keys.Size(), expected_.size());
    for (size_t i = 0; i < expected_.size(); ++i) {
      const auto& key = expected_[i];
      ASSERT_EQ(keys.GetLength(i), key.size());
      EXPECT_TRUE(std::equal(key.begin(), key.end(), keys.Get(i)));
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The copies of appended keys.
  std::vector<std::vector<uint8_t>> expected_{};
};

/*############################################################################*
 * Test definitions: binary keys
 *############################################################################*/

TEST_F(  //
    BinaryKeysFixture,
    AppendedKeysAreRetained)
{
  BinaryKeys keys{kKeyNum};
  AppendRandomKeys(keys, kKeyNum, kMaxRandomKeyLen);
  VerifyKeys(keys);
}

TEST_F(  //
    BinaryKeysFixture,
    LongestKeysAreRetainedWithoutSpanningChunks)
{
  BinaryKeys keys{};
  AppendLongestKeys(keys, kLongKeysPerChunk * kLongKeyChunkNum);
  VerifyKeys(keys);
  EXPECT_EQ(keys.CountRetainedChunks(), kLongKeyChunkNum);
}

TEST_F(  //
    BinaryKeysFixture,
    IsLessFollowsLexicographicalOrder)
{
  BinaryKeys keys{kKeyNum};
  AppendRandomKeys(keys, kKeyNum, kMaxRandomKeyLen);
  for (size_t i = 1; i < kKeyNum; ++i) {
    const auto& lhs = expected_[i - 1];
    const auto& rhs = expected_[i];
    EXPECT_EQ(keys.IsLess(i - 1, i), lhs < rhs);
    EXPECT_EQ(keys.IsLess(i, i - 1), rhs < lhs);
  }
}

TEST_F(  //
    BinaryKeysFixture,
    MovedContainersRetainKeys)
{
  BinaryKeys src{kKeyNum};
  AppendRandomKeys(src, kKeyNum, kMaxRandomKeyLen);
  const BinaryKeys keys{std::move(src)};
  VerifyKeys(keys);
}

TEST_F(  //
    BinaryKeysFixture,
    ReleaseFreesChunksAfterAllTheirKeysAreConsumed)
{
  BinaryKeys keys{};
  AppendLongestKeys(keys, kLongKeysPerChunk * kLongKeyChunkNum);

  for (size_t c = 0; c < kLongKeyChunkNum; ++c) {
    // consume keys in reverse order except for the first one in each chunk
    const auto first = c * kLongKeysPerChunk;
    for (size_t i = first + kLongKeysPerChunk - 1; i > first; --i) {
      keys.Release(i);
    }
    EXPECT_EQ(keys.CountRetainedChunks(), kLongKeyChunkNum - c);

    keys.Release(first);
    EXPECT_EQ(keys.CountRetainedChunks(), kLongKeyChunkNum - c - 1);
  }
}

TEST_F(  //
    BinaryKeysFixture,
    ConcurrentReleaseFreesAllChunks)
{
  constexpr size_t kKeyNumWithChunks = kLongKeysPerChunk * kLongKeyChunkNum;
  BinaryKeys keys{};
  AppendLongestKeys(keys, kKeyNumWithChunks);

  // each thread consumes keys in a strided manner, reading them in advance
  std::vector<std::thread> threads{};
  for (size_t t = 0; t < kThreadNum; ++t) {
    threads.emplace_back([&, t] {
      for (size_t i = t; i < kKeyNumWithChunks; i += kThreadNum) {
        EXPECT_EQ(keys.Get(i)[0], static_cast<uint8_t>(i));
        keys.Release(i);
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }

  EXPECT_EQ(keys.CountRetainedChunks(), 0);
}

/*############################################################################*
 * Test definitions: argument verification
 *############################################################################*/

TEST(BulkloadTest, VerifyFillFactorAcceptsOnlyValuesInRange)
{
  for (const double fill : {0.01, 0.5, 1.0}) {
    EXPECT_NO_THROW(VerifyFillFactor(fill)) << "fill: " << fill;
  }
  for (const double fill : {0.0, -0.5, 1.01, std::numeric_limits<double>::quiet_NaN(),
                            std::numeric_limits<double>::infinity()}) {
    EXPECT_THROW(VerifyFillFactor(fill), std::invalid_argument) << "fill: " << fill;
  }
}

TEST(BulkloadTest, VerifyEntriesPerThreadRejectsZero)
{
  EXPECT_THROW(VerifyEntriesPerThread(0), std::invalid_argument);
  EXPECT_NO_THROW(VerifyEntriesPerThread(1));
  EXPECT_NO_THROW(VerifyEntriesPerThread(kDefaultEntriesPerThread));
}

TEST(BulkloadTest, ThreadNumIsLimitedByEntriesPerThread)
{
  static_assert(GetThreadNum(10, 4, 3) == 4);  // the given threads are enough
  EXPECT_EQ(GetThreadNum(10, 4, 3), 4UL);
  EXPECT_EQ(GetThreadNum(10, 4, 5), 2UL);   // just divisible
  EXPECT_EQ(GetThreadNum(11, 4, 5), 3UL);   // the last thread has fewer entries
  EXPECT_EQ(GetThreadNum(10, 4, 10), 1UL);  // all entries in one thread
  EXPECT_EQ(GetThreadNum(10, 4, 100), 1UL);

  // at least one thread is used
  EXPECT_EQ(GetThreadNum(0, 4, 5), 1UL);
  EXPECT_EQ(GetThreadNum(10, 0, 5), 1UL);

  // the default number assigns millions of entries to each thread
  constexpr auto kNum = kDefaultEntriesPerThread;
  EXPECT_EQ(GetThreadNum(kNum, kTaskNum, kNum), 1UL);
  EXPECT_EQ(GetThreadNum(kNum + 1, kTaskNum, kNum), 2UL);
  EXPECT_EQ(GetThreadNum(kNum * kTaskNum * 2, kTaskNum, kNum), kTaskNum);
}

/*############################################################################*
 * Test definitions: parallel execution
 *############################################################################*/

TEST(BulkloadTest, AllTasksRunOnceAndFirstTaskUsesCallingThread)
{
  std::vector<std::atomic_size_t> counts(kTaskNum);
  std::vector<std::thread::id> ids(kTaskNum);
  RunTasksInParallel(kTaskNum, [&](const size_t id) {
    counts[id].fetch_add(1, std::memory_order_relaxed);
    ids[id] = std::this_thread::get_id();
  });

  for (size_t id = 0; id < kTaskNum; ++id) {
    EXPECT_EQ(counts[id].load(), 1UL) << "task: " << id;
    if (id > 0) {
      EXPECT_NE(ids[id], std::this_thread::get_id()) << "task: " << id;
    }
  }
  EXPECT_EQ(ids[0], std::this_thread::get_id());
}

TEST(BulkloadTest, ZeroOrOneTaskRunsWithoutWorkers)
{
  size_t count = 0;
  RunTasksInParallel(0, [&](size_t /*id*/) { ++count; });
  EXPECT_EQ(count, 0UL);

  std::thread::id tid{};
  RunTasksInParallel(1, [&](size_t /*id*/) {
    ++count;
    tid = std::this_thread::get_id();
  });
  EXPECT_EQ(count, 1UL);
  EXPECT_EQ(tid, std::this_thread::get_id());
}

TEST(BulkloadTest, ExceptionOfSmallestTaskIsRethrownAfterAllTasks)
{
  std::vector<std::atomic_size_t> counts(kTaskNum);
  auto run = [&](const size_t id) {
    counts[id].fetch_add(1, std::memory_order_relaxed);
    if (id % 3 == 1) throw std::runtime_error{std::to_string(id)};
  };

  try {
    RunTasksInParallel(kTaskNum, run);
    FAIL() << "no exception is thrown";
  } catch (const std::runtime_error& e) {
    EXPECT_STREQ(e.what(), "1");  // tasks 1, 4, and 7 throw exceptions
  }
  for (size_t id = 0; id < kTaskNum; ++id) {
    EXPECT_EQ(counts[id].load(), 1UL) << "task: " << id;  // all the tasks have finished
  }
}

TEST(BulkloadTest, ExceptionOfSingleTaskIsPropagated)
{
  EXPECT_THROW(RunTasksInParallel(1, [](size_t /*id*/) { throw std::runtime_error{"0"}; }),
               std::runtime_error);
}

/*############################################################################*
 * Test definitions: copying binary keys
 *############################################################################*/

TEST(BulkloadTest, FixedLengthKeysAreCopiedAsBinaryData)
{
  const auto& entries = MakeFixEntries(kEntryNum);
  size_t verified = 0;
  const auto& keys = CopyBinaryKeys(entries, [&](const size_t key_len, const size_t pay_len) {
    EXPECT_EQ(key_len, kLen);
    EXPECT_EQ(pay_len, sizeof(uint64_t));
    ++verified;
  });

  EXPECT_EQ(verified, kEntryNum);
  ASSERT_EQ(keys.Size(), kEntryNum);
  for (size_t i = 0; i < kEntryNum; ++i) {
    ASSERT_EQ(keys.GetLength(i), kLen);
    const auto* expected = ConvertToBinaryData(std::get<0>(entries[i]));
    EXPECT_TRUE(std::equal(expected, expected + kLen, keys.Get(i))) << "position: " << i;
  }
}

TEST(BulkloadTest, VariableLengthKeysAreCopiedWithTheirLengths)
{
  // a shorter key precedes the keys that have it as a prefix
  std::vector<std::string> strs = {"", "a", "ab", "abc", "b", "ba"};
  std::vector<VarEntry> entries{};
  for (size_t i = 0; i < strs.size(); ++i) {
    entries.emplace_back(reinterpret_cast<std::byte*>(strs[i].data()), i, strs[i].size());
  }

  const auto& keys = CopyBinaryKeys(entries, kAcceptAll);
  ASSERT_EQ(keys.Size(), strs.size());
  for (size_t i = 0; i < strs.size(); ++i) {
    ASSERT_EQ(keys.GetLength(i), strs[i].size());
    EXPECT_TRUE(std::equal(strs[i].begin(), strs[i].end(), keys.Get(i))) << "position: " << i;
  }
}

TEST(BulkloadTest, UnsortedOrDuplicateKeysThrowExceptions)
{
  auto unsorted = MakeFixEntries(kEntryNum);
  std::swap(unsorted[kEntryNum - 2], unsorted[kEntryNum - 1]);
  EXPECT_THROW(std::ignore = CopyBinaryKeys(unsorted, kAcceptAll), std::invalid_argument);

  auto duplicate = MakeFixEntries(kEntryNum);
  std::get<0>(duplicate[kEntryNum / 2]) = std::get<0>(duplicate[kEntryNum / 2 - 1]);
  EXPECT_THROW(std::ignore = CopyBinaryKeys(duplicate, kAcceptAll), std::invalid_argument);

  // negative keys must precede positive ones
  const std::vector<FixEntry> signs = {{1, 0}, {-1, 0}};
  EXPECT_THROW(std::ignore = CopyBinaryKeys(signs, kAcceptAll), std::invalid_argument);
}

TEST(BulkloadTest, ExceptionsOfVerifiersArePropagated)
{
  const auto& entries = MakeFixEntries(kEntryNum);
  size_t verified = 0;
  auto verifier = [&](size_t /*key_len*/, size_t /*pay_len*/) {
    if (++verified > kEntryNum / 2) throw std::length_error{"too long"};
  };
  EXPECT_THROW(std::ignore = CopyBinaryKeys(entries, verifier), std::length_error);
  EXPECT_EQ(verified, kEntryNum / 2 + 1);  // stopped at the first invalid entry
}

}  // namespace dbgroup::index::bulkload::test
