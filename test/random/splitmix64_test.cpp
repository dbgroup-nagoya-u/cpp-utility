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
#include "dbgroup/random/splitmix64.hpp"

// C++ standard libraries
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/random/zipf.hpp"

namespace dbgroup::random::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The number of values for comparing two sequences.
constexpr size_t kCompareNum = 10'000;

/// @brief The number of samples for statistical tests.
constexpr size_t kSampleNum = 1'000'000;

/// @brief The number of buckets for chi-squared tests.
constexpr size_t kBucketNum = 64;

/*############################################################################*
 * Static assertions
 *############################################################################*/

static_assert(std::uniform_random_bit_generator<SplitMix64>);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(SplitMix64Test, GeneratedValuesMatchReferenceOnes)
{
  // the reference values for the seed 1234567
  constexpr std::array<uint64_t, 5> kExpected{
      6457827717110365317ULL, 3203168211198807973ULL,  9817491932198370423ULL,
      4593380528125082431ULL, 16408922859458223821ULL,
  };
  SplitMix64 rand{1234567};
  for (const auto expected : kExpected) {
    EXPECT_EQ(rand(), expected);
  }
}

TEST(SplitMix64Test, GeneratorCanBeUsedAtCompileTime)
{
  constexpr auto kFirst = [] {
    SplitMix64 rand{1234567};
    return rand();
  }();
  static_assert(kFirst == 6457827717110365317ULL);
}

TEST(SplitMix64Test, SameSeedsGenerateSameSequences)
{
  SplitMix64 rand1{kRandomSeed};
  SplitMix64 rand2{kRandomSeed};
  SplitMix64 rand3{kRandomSeed + 1};
  size_t mismatches = 0;
  size_t matches = 0;
  for (size_t i = 0; i < kCompareNum; ++i) {
    const auto val = rand1();
    mismatches += val != rand2();
    matches += val == rand3();
  }
  EXPECT_EQ(mismatches, 0);
  EXPECT_EQ(matches, 0);
}

TEST(SplitMix64Test, GeneratedValuesAreUniform)
{
  // check the upper and lower bits by using chi-squared tests
  SplitMix64 rand{kRandomSeed};
  std::vector<size_t> upper(kBucketNum, 0);
  std::vector<size_t> lower(kBucketNum, 0);
  for (size_t i = 0; i < kSampleNum; ++i) {
    const auto val = rand();
    ++upper[val >> 58U];
    ++lower[val & (kBucketNum - 1)];
  }

  constexpr auto kExpected = static_cast<double>(kSampleNum) / kBucketNum;
  constexpr auto kDF = static_cast<double>(kBucketNum - 1);
  for (const auto* counts : {&upper, &lower}) {
    auto stat = 0.0;
    for (const auto cnt : *counts) {
      const auto diff = static_cast<double>(cnt) - kExpected;
      stat += diff * diff / kExpected;
    }
    EXPECT_LT(stat, kDF + 6.0 * std::sqrt(2.0 * kDF));
  }
}

TEST(SplitMix64Test, GeneratorWorksWithDistributions)
{
  SplitMix64 rand{kRandomSeed};
  std::uniform_int_distribution<uint64_t> uniform{0, 9};
  const ApproxZipfDistribution<uint64_t> zipf{0, 999, 1.0};
  size_t out_of_range = 0;
  for (size_t i = 0; i < kCompareNum; ++i) {
    out_of_range += uniform(rand) > 9;
    out_of_range += zipf(rand) > 999;
  }
  EXPECT_EQ(out_of_range, 0);
}

}  // namespace dbgroup::random::test
