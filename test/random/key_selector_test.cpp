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
#include "dbgroup/random/key_selector.hpp"

// C++ standard libraries
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <stdexcept>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/random/permutation.hpp"
#include "dbgroup/random/splitmix64.hpp"
#include "dbgroup/random/zipf.hpp"

namespace dbgroup::random::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of keys for testing.
constexpr uint64_t kKeyNum = 1'000;

/// @brief The current number of records for testing growing datasets.
constexpr uint64_t kCount = 600;

/// @brief The number of samples for statistical tests.
constexpr size_t kSampleNum = 1'000'000;

/// @brief The number of samples for comparing two sequences.
constexpr size_t kCompareNum = 10'000;

/*############################################################################*
 * Static assertions
 *############################################################################*/

static_assert(StaticKeySelectorClass<UniformKeySelector>);
static_assert(GrowingKeySelectorClass<UniformKeySelector>);
static_assert(StaticKeySelectorClass<ZipfianKeySelector>);
static_assert(!GrowingKeySelectorClass<ZipfianKeySelector>);
static_assert(StaticKeySelectorClass<ScrambledZipfianKeySelector>);
static_assert(GrowingKeySelectorClass<ScrambledZipfianKeySelector>);
static_assert(!StaticKeySelectorClass<LatestKeySelector>);
static_assert(GrowingKeySelectorClass<LatestKeySelector>);

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param zipf A Zipf distribution over [0, `n`).
 * @param n The number of bins.
 * @return The probability mass of each bin.
 */
auto
GetPMF(  //
    const ApproxZipfDistribution<uint64_t>& zipf,
    const uint64_t n)  //
    -> std::vector<double>
{
  std::vector<double> pmf(n);
  auto prev = 0.0;
  for (uint64_t i = 0; i < n; ++i) {
    const auto cdf = zipf.GetCDF(i);
    pmf[i] = cdf - prev;
    prev = cdf;
  }
  return pmf;
}

/**
 * @brief Check sampled values follow given weights by using a chi-squared
 * test.
 *
 * The weights are normalized, and the test fails if the statistic exceeds its
 * mean by six standard deviations.
 *
 * @param sample A function for sampling a value in [0, `weights.size()`).
 * @param weights The unnormalized probability of each value.
 */
void
CheckFrequencies(  //
    const std::function<uint64_t()>& sample,
    const std::vector<double>& weights)
{
  const auto n = weights.size();
  std::vector<size_t> counts(n, 0);
  size_t out_of_range = 0;
  for (size_t i = 0; i < kSampleNum; ++i) {
    const auto val = sample();
    if (val >= n) {
      ++out_of_range;
      continue;
    }
    ++counts[val];
  }
  ASSERT_EQ(out_of_range, 0);

  auto sum = 0.0;
  for (const auto w : weights) {
    sum += w;
  }
  auto stat = 0.0;
  for (size_t i = 0; i < n; ++i) {
    const auto expected = weights[i] / sum * kSampleNum;
    const auto diff = static_cast<double>(counts[i]) - expected;
    stat += diff * diff / expected;
  }
  const auto df = static_cast<double>(n - 1);
  EXPECT_LT(stat, df + 6.0 * std::sqrt(2.0 * df));
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(KeySelectorTest, InvalidArgumentsThrowExceptions)
{
  EXPECT_THROW(UniformKeySelector{0}, std::runtime_error);
  EXPECT_THROW(ZipfianKeySelector{0}, std::runtime_error);
  EXPECT_THROW(ScrambledZipfianKeySelector{0}, std::runtime_error);
  EXPECT_THROW(LatestKeySelector{0}, std::runtime_error);
}

TEST(KeySelectorTest, GettersReturnGivenParameters)
{
  EXPECT_EQ(ScrambledZipfianKeySelector{kKeyNum}.GetKeyNum(), kKeyNum);
  EXPECT_EQ(LatestKeySelector{kKeyNum}.GetMaxCount(), kKeyNum);
}

TEST(KeySelectorTest, UniformKeysFollowUniformDistribution)
{
  const UniformKeySelector selector{kKeyNum};
  SplitMix64 rand{kRandomSeed};
  CheckFrequencies([&] { return selector(rand); }, std::vector<double>(kKeyNum, 1.0));
  CheckFrequencies([&] { return selector(rand, kCount); }, std::vector<double>(kCount, 1.0));
}

TEST(KeySelectorTest, ZipfianKeysAreAdjacentFromHead)
{
  const ZipfianKeySelector selector{kKeyNum};
  EXPECT_EQ(selector.GetOffset(), 0);

  // the i-th position has the i-th largest probability
  const ApproxZipfDistribution<uint64_t> zipf{0, kKeyNum - 1, kDefaultKeySkew};
  SplitMix64 rand{kRandomSeed};
  CheckFrequencies([&] { return selector(rand); }, GetPMF(zipf, kKeyNum));
}

TEST(KeySelectorTest, ZipfianKeysAreAdjacentFromSeededOffset)
{
  const ZipfianKeySelector head{kKeyNum};
  const ZipfianKeySelector seeded{kKeyNum, kDefaultKeySkew, kRandomSeed};
  const ZipfianKeySelector other{kKeyNum, kDefaultKeySkew, kRandomSeed + 1};
  const auto offset = seeded.GetOffset();
  EXPECT_LT(offset, kKeyNum);
  EXPECT_NE(offset, other.GetOffset());

  // seeded selectors shift the positions of the head one cyclically
  SplitMix64 rand1{kRandomSeed};
  SplitMix64 rand2{kRandomSeed};
  size_t mismatches = 0;
  for (size_t i = 0; i < kCompareNum; ++i) {
    mismatches += seeded(rand1) != (head(rand2) + offset) % kKeyNum;
  }
  EXPECT_EQ(mismatches, 0);
}

TEST(KeySelectorTest, ScrambledZipfianKeysAreScatteredByPermutation)
{
  const ScrambledZipfianKeySelector selector{kKeyNum, kDefaultKeySkew, kRandomSeed};
  const ApproxZipfDistribution<uint64_t> zipf{0, kKeyNum - 1, kDefaultKeySkew};
  const Permutation<uint64_t> perm{0, kKeyNum - 1, kRandomSeed};

  // the position of each rank is decided by the permutation
  const auto pmf = GetPMF(zipf, kKeyNum);
  std::vector<double> weights(kKeyNum);
  for (uint64_t r = 0; r < kKeyNum; ++r) {
    weights[perm(r)] = pmf[r];
  }
  SplitMix64 rand{kRandomSeed};
  CheckFrequencies([&] { return selector(rand); }, weights);

  // growing datasets keep the popularity of existing records
  for (uint64_t i = kCount; i < kKeyNum; ++i) {
    weights[i] = 0.0;
  }
  weights.resize(kCount);
  CheckFrequencies([&] { return selector(rand, kCount); }, weights);

  // the full count is equivalent to the static case
  SplitMix64 rand1{kRandomSeed};
  SplitMix64 rand2{kRandomSeed};
  size_t mismatches = 0;
  for (size_t i = 0; i < kCompareNum; ++i) {
    mismatches += selector(rand1) != selector(rand2, kKeyNum);
  }
  EXPECT_EQ(mismatches, 0);
}

TEST(KeySelectorTest, LatestKeysPreferRecentRecords)
{
  const LatestKeySelector selector{kKeyNum};
  const ApproxZipfDistribution<uint64_t> zipf{0, kKeyNum - 1, kDefaultKeySkew};
  const auto pmf = GetPMF(zipf, kKeyNum);
  SplitMix64 rand{kRandomSeed};
  for (const auto count : {uint64_t{1}, kCount, kKeyNum}) {
    // the i-th latest record has the i-th largest probability
    std::vector<double> weights(count);
    for (uint64_t r = 0; r < count; ++r) {
      weights[count - 1 - r] = pmf[r];
    }
    if (count == 1) {
      EXPECT_EQ(selector(rand, count), 0);
      continue;
    }
    CheckFrequencies([&] { return selector(rand, count); }, weights);
  }
}

}  // namespace dbgroup::random::test
