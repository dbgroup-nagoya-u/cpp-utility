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
#include "dbgroup/index/binary_keys.hpp"

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <random>
#include <thread>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of keys for testing.
constexpr size_t kKeyNum = 1E5;

/// @brief The maximum length of random keys.
constexpr size_t kMaxRandomKeyLen = 32;

/// @brief The number of the longest keys in one chunk.
constexpr size_t kLongKeysPerChunk = BinaryKeys::kChunkSize / BinaryKeys::kMaxKeyLen;

/// @brief The number of chunks for the longest keys.
constexpr size_t kLongKeyChunkNum = 4;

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
 * Unit test definitions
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

}  // namespace dbgroup::index::test
