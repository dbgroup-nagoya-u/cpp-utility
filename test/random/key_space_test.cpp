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
#include "dbgroup/random/key_space.hpp"

// C++ standard libraries
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"

namespace dbgroup::random::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of keys for testing.
constexpr size_t kKeyNum = 100'000;

/// @brief The number of keys that narrow distributions cannot provide.
constexpr size_t kSmallKeyNum = 1'000;

/// @brief The number of keys for checking multiple threads.
constexpr size_t kLargeKeyNum = 1'000'000;

/// @brief The numbers of threads for checking keys independent of threads.
constexpr size_t kThreadNums[] = {2, 3, 8, 16};

/// @brief The maximum value of keys.
constexpr uint64_t kMaxKey = std::numeric_limits<uint64_t>::max();

/// @brief The parameters of lognormal distributions for testing.
constexpr double kMu = 0.0;
constexpr double kSigma = 2.0;
constexpr double kScale = 1e9;

/// @brief The parameters of Gaussian mixtures for testing.
constexpr GaussianComponent kComponents[] = {
    {.mean = 1e12, .stddev = 1e9, .weight = 1.0},
    {.mean = 5e12, .stddev = 1e9, .weight = 3.0},
};

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param keys Generated keys.
 * @param key_num The expected number of keys.
 */
void
VerifySortedUniqueKeys(  //
    const std::vector<uint64_t>& keys,
    const size_t key_num)
{
  ASSERT_EQ(keys.size(), key_num);
  EXPECT_TRUE(std::ranges::adjacent_find(keys, std::greater_equal{}) == keys.end());
}

/*############################################################################*
 * Unit test definitions for uniform distributions
 *############################################################################*/

TEST(KeySpaceTest, UniformKeysAreSortedAndUnique)
{
  const auto& keys = GenerateUniformKeys(kKeyNum, kRandomSeed);
  VerifySortedUniqueKeys(keys, kKeyNum);

  // keys spread over the whole range
  EXPECT_LT(keys.front(), kMaxKey / 1'000);
  EXPECT_GT(keys.back(), kMaxKey - (kMaxKey / 1'000));
}

TEST(KeySpaceTest, UniformKeysAreWithinGivenRange)
{
  constexpr uint64_t kMin = 1'000;
  constexpr uint64_t kMax = 1'000'000'000;

  const auto& keys = GenerateUniformKeys(kKeyNum, kRandomSeed, kMin, kMax);
  VerifySortedUniqueKeys(keys, kKeyNum);
  EXPECT_GE(keys.front(), kMin);
  EXPECT_LE(keys.back(), kMax);

  // each half of the range has about half of the keys
  const auto mid = std::lower_bound(keys.begin(), keys.end(), kMin + ((kMax - kMin) / 2));
  const auto lower_num = static_cast<double>(mid - keys.begin());
  EXPECT_NEAR(lower_num / kKeyNum, 0.5, 0.01);
}

TEST(KeySpaceTest, UniformKeysFillDenseRanges)
{
  constexpr uint64_t kMin = 10;

  // all the integers in a range
  auto keys = GenerateUniformKeys(kKeyNum, kRandomSeed, kMin, kMin + kKeyNum - 1);
  VerifySortedUniqueKeys(keys, kKeyNum);
  EXPECT_EQ(keys.front(), kMin);
  EXPECT_EQ(keys.back(), kMin + kKeyNum - 1);

  // a half of the integers in a range
  keys = GenerateUniformKeys(kKeyNum, kRandomSeed, kMin, kMin + (2 * kKeyNum) - 1);
  VerifySortedUniqueKeys(keys, kKeyNum);
  EXPECT_GE(keys.front(), kMin);
  EXPECT_LE(keys.back(), kMin + (2 * kKeyNum) - 1);

  // ranges at the end of 64-bit integers
  keys = GenerateUniformKeys(kKeyNum, kRandomSeed, kMaxKey - kKeyNum + 1, kMaxKey);
  VerifySortedUniqueKeys(keys, kKeyNum);
  EXPECT_EQ(keys.back(), kMaxKey);
}

TEST(KeySpaceTest, UniformKeysDependOnlyOnSeeds)
{
  EXPECT_EQ(GenerateUniformKeys(kKeyNum, kRandomSeed), GenerateUniformKeys(kKeyNum, kRandomSeed));
  EXPECT_NE(GenerateUniformKeys(kKeyNum, kRandomSeed),
            GenerateUniformKeys(kKeyNum, kRandomSeed + 1));

  // keys must not change between versions and platforms (the first three
  // outputs of SplitMix64 with the first output of SplitMix64 with seed zero)
  const std::vector<uint64_t> expected{
      0x631a9154fbabf717ULL,
      0xa706dd2f4d197e6fULL,
      0xb382a305f4414f5eULL,
  };
  EXPECT_EQ(GenerateUniformKeys(expected.size(), 0), expected);
}

TEST(KeySpaceTest, UniformKeysDoNotDependOnThreads)
{
  const auto& expected = GenerateUniformKeys(kLargeKeyNum, kRandomSeed);
  VerifySortedUniqueKeys(expected, kLargeKeyNum);
  for (const auto thread_num : kThreadNums) {
    EXPECT_EQ(GenerateUniformKeys(kLargeKeyNum, kRandomSeed, 0, kMaxKey, thread_num), expected);
  }
}

TEST(KeySpaceTest, UniformKeysRejectInvalidRanges)
{
  EXPECT_TRUE(GenerateUniformKeys(0, kRandomSeed).empty());
  EXPECT_EQ(GenerateUniformKeys(1, kRandomSeed, 5, 5), std::vector<uint64_t>{5});
  EXPECT_THROW(GenerateUniformKeys(1, kRandomSeed, 6, 5), std::invalid_argument);
  EXPECT_THROW(GenerateUniformKeys(11, kRandomSeed, 0, 9), std::invalid_argument);
  EXPECT_THROW(GenerateUniformKeys(1, kRandomSeed, 0, kMaxKey, 0), std::invalid_argument);
}

/*############################################################################*
 * Unit test definitions for lognormal distributions
 *############################################################################*/

TEST(KeySpaceTest, LogNormalKeysFollowGivenParameters)
{
  const auto& keys = GenerateLogNormalKeys(kKeyNum, kRandomSeed, kMu, kSigma, kScale);
  VerifySortedUniqueKeys(keys, kKeyNum);

  // the logarithm of keys follows the normal distribution
  double sum = 0.0;
  double sq_sum = 0.0;
  for (const auto key : keys) {
    const auto val = std::log(static_cast<double>(key) / kScale);
    sum += val;
    sq_sum += val * val;
  }
  const auto mean = sum / kKeyNum;
  EXPECT_NEAR(mean, kMu, 0.05);
  EXPECT_NEAR(std::sqrt((sq_sum / kKeyNum) - (mean * mean)), kSigma, 0.05);
}

TEST(KeySpaceTest, LogNormalKeysDependOnlyOnSeeds)
{
  EXPECT_EQ(GenerateLogNormalKeys(kKeyNum, kRandomSeed, kMu, kSigma, kScale),
            GenerateLogNormalKeys(kKeyNum, kRandomSeed, kMu, kSigma, kScale));
  EXPECT_NE(GenerateLogNormalKeys(kKeyNum, kRandomSeed, kMu, kSigma, kScale),
            GenerateLogNormalKeys(kKeyNum, kRandomSeed + 1, kMu, kSigma, kScale));
}

TEST(KeySpaceTest, LogNormalKeysDoNotDependOnThreads)
{
  const auto& expected = GenerateLogNormalKeys(kLargeKeyNum, kRandomSeed, kMu, kSigma, kScale);
  VerifySortedUniqueKeys(expected, kLargeKeyNum);
  for (const auto thread_num : kThreadNums) {
    EXPECT_EQ(GenerateLogNormalKeys(kLargeKeyNum, kRandomSeed, kMu, kSigma, kScale, thread_num),
              expected);
  }

  // many duplicates require multiple rounds of sampling
  constexpr double kDenseScale = 1e6;
  const auto& dense = GenerateLogNormalKeys(kLargeKeyNum, kRandomSeed, kMu, 1.0, kDenseScale);
  VerifySortedUniqueKeys(dense, kLargeKeyNum);
  for (const auto thread_num : kThreadNums) {
    EXPECT_EQ(GenerateLogNormalKeys(kLargeKeyNum, kRandomSeed, kMu, 1.0, kDenseScale, thread_num),
              dense);
  }
}

TEST(KeySpaceTest, LogNormalKeysRejectInvalidParameters)
{
  constexpr auto kInf = std::numeric_limits<double>::infinity();

  EXPECT_THROW(GenerateLogNormalKeys(1, kRandomSeed, kInf, kSigma, kScale), std::invalid_argument);
  EXPECT_THROW(GenerateLogNormalKeys(1, kRandomSeed, kMu, 0.0, kScale), std::invalid_argument);
  EXPECT_THROW(GenerateLogNormalKeys(1, kRandomSeed, kMu, kSigma, -1.0), std::invalid_argument);
  EXPECT_THROW(GenerateLogNormalKeys(1, kRandomSeed, kMu, kSigma, kScale, 0),
               std::invalid_argument);

  // too narrow or out of the range of keys
  EXPECT_THROW(GenerateLogNormalKeys(kSmallKeyNum, kRandomSeed, kMu, 0.01, 1.0),
               std::runtime_error);
  EXPECT_THROW(GenerateLogNormalKeys(1, kRandomSeed, 100.0, kSigma, kScale), std::runtime_error);
}

/*############################################################################*
 * Unit test definitions for Gaussian mixtures
 *############################################################################*/

TEST(KeySpaceTest, GaussianMixtureKeysFollowGivenWeights)
{
  const auto& keys = GenerateGaussianMixtureKeys(kKeyNum, kRandomSeed, kComponents);
  VerifySortedUniqueKeys(keys, kKeyNum);

  // keys gather around each mean according to the weights
  const auto mid = std::lower_bound(keys.begin(), keys.end(), static_cast<uint64_t>(3e12));
  const auto lower_num = static_cast<double>(mid - keys.begin());
  EXPECT_NEAR(lower_num / kKeyNum, 0.25, 0.01);
  EXPECT_GT(keys.front(), static_cast<uint64_t>(0.99e12));
  EXPECT_LT(keys.back(), static_cast<uint64_t>(5.01e12));
  EXPECT_LT(*std::prev(mid), static_cast<uint64_t>(1.01e12));
  EXPECT_GT(*mid, static_cast<uint64_t>(4.99e12));
}

TEST(KeySpaceTest, GaussianMixtureKeysDependOnlyOnSeeds)
{
  EXPECT_EQ(GenerateGaussianMixtureKeys(kKeyNum, kRandomSeed, kComponents),
            GenerateGaussianMixtureKeys(kKeyNum, kRandomSeed, kComponents));
  EXPECT_NE(GenerateGaussianMixtureKeys(kKeyNum, kRandomSeed, kComponents),
            GenerateGaussianMixtureKeys(kKeyNum, kRandomSeed + 1, kComponents));
}

TEST(KeySpaceTest, GaussianMixtureKeysDoNotDependOnThreads)
{
  const auto& expected = GenerateGaussianMixtureKeys(kLargeKeyNum, kRandomSeed, kComponents);
  VerifySortedUniqueKeys(expected, kLargeKeyNum);
  for (const auto thread_num : kThreadNums) {
    EXPECT_EQ(GenerateGaussianMixtureKeys(kLargeKeyNum, kRandomSeed, kComponents, thread_num),
              expected);
  }
}

TEST(KeySpaceTest, GaussianMixtureKeysRejectInvalidParameters)
{
  const std::vector<GaussianComponent> empty{};
  EXPECT_THROW(GenerateGaussianMixtureKeys(1, kRandomSeed, empty), std::invalid_argument);
  EXPECT_THROW(GenerateGaussianMixtureKeys(1, kRandomSeed, kComponents, 0), std::invalid_argument);

  const std::vector<GaussianComponent> zero_stddev{{.mean = 1e9, .stddev = 0.0, .weight = 1.0}};
  EXPECT_THROW(GenerateGaussianMixtureKeys(1, kRandomSeed, zero_stddev), std::invalid_argument);

  const std::vector<GaussianComponent> zero_weight{{.mean = 1e9, .stddev = 1.0, .weight = 0.0}};
  EXPECT_THROW(GenerateGaussianMixtureKeys(1, kRandomSeed, zero_weight), std::invalid_argument);

  // too narrow or out of the range of keys
  const std::vector<GaussianComponent> narrow{{.mean = 1e9, .stddev = 1.0, .weight = 1.0}};
  EXPECT_THROW(GenerateGaussianMixtureKeys(kSmallKeyNum, kRandomSeed, narrow), std::runtime_error);
  const std::vector<GaussianComponent> negative{{.mean = -1e9, .stddev = 1.0, .weight = 1.0}};
  EXPECT_THROW(GenerateGaussianMixtureKeys(1, kRandomSeed, negative), std::runtime_error);
}

}  // namespace dbgroup::random::test
