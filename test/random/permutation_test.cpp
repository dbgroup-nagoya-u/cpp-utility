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
#include "dbgroup/random/permutation.hpp"

// C++ standard libraries
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <unordered_set>
#include <utility>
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

/// @brief The numbers of values for checking bijectivity.
constexpr uint64_t kValueNums[] = {1, 2, 3, 10, 1'000, 65'536, 65'537, 1'000'000};

/// @brief The number of values for checking large ranges.
constexpr size_t kSampleNum = 100'000;

/// @brief The numbers of threads for checking results independent of threads.
constexpr size_t kThreadNums[] = {1, 3, 8, 16};

/// @brief The number of buckets for chi-squared tests.
constexpr size_t kBucketNum = 50;

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

template <class IntType>
class PermutationFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Type aliases and constants
   *##########################################################################*/

  using Permutation_t = Permutation<IntType>;
  using UInt = std::make_unsigned_t<IntType>;

  static constexpr IntType kLowest = std::numeric_limits<IntType>::lowest();
  static constexpr IntType kHighest = std::numeric_limits<IntType>::max();

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param val A target value.
   * @param min The minimum value.
   * @return The ID of a value in [`min`, `min + n`).
   */
  static auto
  ToID(  //
      const IntType val,
      const IntType min)  //
      -> uint64_t
  {
    return static_cast<UInt>(static_cast<UInt>(val) - static_cast<UInt>(min));
  }

  /**
   * @param id A target ID.
   * @param min The minimum value.
   * @return The value of an ID in [`min`, `min + n`).
   */
  static auto
  ToValue(  //
      const uint64_t id,
      const IntType min)  //
      -> IntType
  {
    return static_cast<IntType>(static_cast<UInt>(min) + static_cast<UInt>(id));
  }

  /**
   * @brief Check a permutation maps [`min`, `min + n`) onto itself.
   */
  static void
  CheckBijectivity(  //
      const Permutation_t& perm,
      const IntType min,
      const uint64_t n)
  {
    // NOLINTNEXTLINE(misc-const-correctness): false positive in templates
    std::vector<uint8_t> seen(n, 0);
    size_t out_of_range = 0;
    size_t duplicates = 0;
    for (uint64_t i = 0; i < n; ++i) {
      const auto id = ToID(perm(ToValue(i, min)), min);
      if (id >= n) {
        ++out_of_range;
        continue;
      }
      duplicates += seen[id];
      seen[id] = 1;
    }
    EXPECT_EQ(out_of_range, 0) << "n=" << n;
    EXPECT_EQ(duplicates, 0) << "n=" << n;
  }

  /**
   * @brief Check permuted values of consecutive inputs are scattered uniformly
   * by using a chi-squared test.
   *
   * The test fails if the statistic exceeds its mean by six standard
   * deviations.
   */
  static void
  CheckScattering(  //
      const Permutation_t& perm,
      const IntType min,
      const uint64_t n)
  {
    std::vector<size_t> counts(kBucketNum, 0);
    for (uint64_t i = 0; i < kSampleNum; ++i) {
      const auto id = ToID(perm(ToValue(i, min)), min);
      const auto bucket = static_cast<size_t>(static_cast<double>(id) / static_cast<double>(n)
                                              * static_cast<double>(kBucketNum));
      ++counts[std::min(bucket, kBucketNum - 1)];
    }

    constexpr auto kExpected = static_cast<double>(kSampleNum) / kBucketNum;
    auto stat = 0.0;
    for (const auto cnt : counts) {
      const auto diff = static_cast<double>(cnt) - kExpected;
      stat += diff * diff / kExpected;
    }
    constexpr auto kDF = static_cast<double>(kBucketNum - 1);
    EXPECT_LT(stat, kDF + 6.0 * std::sqrt(2.0 * kDF)) << "n=" << n;
  }

  /**
   * @return The number of different values between two permutations.
   */
  static auto
  CountMismatches(  //
      const Permutation_t& lhs,
      const Permutation_t& rhs,
      const IntType min)  //
      -> size_t
  {
    size_t mismatches = 0;
    for (uint64_t i = 0; i < kSampleNum; ++i) {
      const auto val = ToValue(i, min);
      mismatches += lhs(val) != rhs(val);
    }
    return mismatches;
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  void
  VerifyDefaultConstructor()
  {
    const Permutation_t perm{};
    EXPECT_EQ(perm(0), 0);
  }

  void
  VerifyInvalidRanges()
  {
    EXPECT_THROW((Permutation_t{1, 0}), std::runtime_error);
    EXPECT_THROW((Permutation_t{kHighest, kLowest}), std::runtime_error);
  }

  void
  VerifyBijectivity()
  {
    for (const auto n : kValueNums) {
      for (const auto min : {kLowest, static_cast<IntType>(kHighest - (n - 1))}) {
        const Permutation_t perm{min, ToValue(n - 1, min), kRandomSeed};
        CheckBijectivity(perm, min, n);
      }
    }
  }

  void
  VerifyFullRange()
  {
    const Permutation_t perm{kLowest, kHighest, kRandomSeed};
    std::unordered_set<IntType> results{};
    for (uint64_t i = 0; i < kSampleNum; ++i) {
      results.emplace(perm(ToValue(i, kLowest)));
    }
    EXPECT_EQ(results.size(), kSampleNum);
    CheckScattering(perm, kLowest, uint64_t{std::numeric_limits<UInt>::max()});
  }

  void
  VerifyScattering()
  {
    for (const uint64_t n : {1'000'000UL, 123'456'789UL}) {
      for (const auto min : {kLowest, static_cast<IntType>(kHighest - (n - 1))}) {
        const Permutation_t perm{min, ToValue(n - 1, min), kRandomSeed};
        CheckScattering(perm, min, n);
      }
    }
  }

  void
  VerifySeeds()
  {
    constexpr uint64_t kN = 1'000'000;
    const auto max = ToValue(kN - 1, kLowest);
    const Permutation_t perm{kLowest, max, kRandomSeed};
    EXPECT_EQ(CountMismatches(perm, Permutation_t{kLowest, max, kRandomSeed}, kLowest), 0);
    EXPECT_GT(CountMismatches(perm, Permutation_t{kLowest, max, kRandomSeed + 1}, kLowest),
              kSampleNum * 9 / 10);
  }

  void
  VerifyCopyAndMove()
  {
    const Permutation_t perm{kLowest, ToValue(1'000'000 - 1, kLowest), kRandomSeed};

    // copy constructors and assignment operators
    Permutation_t copy{perm};
    EXPECT_EQ(CountMismatches(perm, copy, kLowest), 0);
    copy = Permutation_t{};
    copy = perm;
    EXPECT_EQ(CountMismatches(perm, copy, kLowest), 0);

    // move constructors and assignment operators
    Permutation_t move{std::move(copy)};
    EXPECT_EQ(CountMismatches(perm, move, kLowest), 0);
    move = Permutation_t{};
    move = Permutation_t{perm};
    EXPECT_EQ(CountMismatches(perm, move, kLowest), 0);
  }

  /**
   * @brief Check sorted images are equal to sorted permuted values.
   */
  static void
  VerifySortedImages()
  {
    constexpr uint64_t kRangeSize = 1'000'000;
    const auto min = ToValue(5, kLowest);
    const Permutation_t perm{min, ToValue(kRangeSize - 1, min), kRandomSeed};
    const Permutation_t full{kLowest, kHighest, kRandomSeed};

    // check marking in bitmaps, all the values, sorting, and empty outputs
    const auto check = [](const Permutation_t& p, const IntType p_min, const size_t count) {
      std::vector<IntType> expected{};
      expected.reserve(count);
      for (size_t i = 0; i < count; ++i) {
        expected.emplace_back(p(ToValue(i, p_min)));
      }
      std::sort(expected.begin(), expected.end());
      for (const auto thread_num : kThreadNums) {
        EXPECT_EQ(p.SortedImages(count, thread_num), expected)
            << "count=" << count << ", thread_num=" << thread_num;
      }
    };
    check(perm, min, kRangeSize * 3 / 10);
    check(perm, min, kRangeSize);
    check(perm, min, kRangeSize / 100);
    check(perm, min, 0);
    check(full, kLowest, kSampleNum);
  }

  /**
   * @brief Check sorted images reject invalid arguments.
   */
  static void
  VerifyInvalidSortedImages()
  {
    const Permutation_t perm{0, 9};
    EXPECT_EQ(perm.SortedImages(10).size(), 10);
    EXPECT_THROW(static_cast<void>(perm.SortedImages(11)), std::invalid_argument);
    EXPECT_THROW(static_cast<void>(perm.SortedImages(1, 0)), std::invalid_argument);
  }
};

/*############################################################################*
 * Preparation for typed testing
 *############################################################################*/

using IntegralTypes = ::testing::Types<int32_t, int64_t, uint32_t, uint64_t>;
TYPED_TEST_SUITE(PermutationFixture, IntegralTypes);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(PermutationTest, PermutationCanBeEvaluatedAtCompileTime)
{
  constexpr Permutation<uint64_t> kPerm{0, 9};
  static_assert(kPerm(0) <= 9);
  static_assert(kPerm(0) != kPerm(1));
}

TYPED_TEST(PermutationFixture, DefaultConstructorAlwaysReturnsZero)
{
  TestFixture::VerifyDefaultConstructor();
}

TYPED_TEST(PermutationFixture, InvalidRangesThrowExceptions) { TestFixture::VerifyInvalidRanges(); }

TYPED_TEST(PermutationFixture, PermutationsAreBijective) { TestFixture::VerifyBijectivity(); }

TYPED_TEST(PermutationFixture, FullRangeCanBePermuted) { TestFixture::VerifyFullRange(); }

TYPED_TEST(PermutationFixture, ConsecutiveValuesAreScattered) { TestFixture::VerifyScattering(); }

TYPED_TEST(PermutationFixture, SeedsSelectDifferentPermutations) { TestFixture::VerifySeeds(); }

TYPED_TEST(PermutationFixture, CopiedAndMovedInstancesReturnSameValues)
{
  TestFixture::VerifyCopyAndMove();
}

TYPED_TEST(PermutationFixture, SortedImagesAreSortedPermutedValues)
{
  TestFixture::VerifySortedImages();
}

TYPED_TEST(PermutationFixture, SortedImagesRejectInvalidArguments)
{
  TestFixture::VerifyInvalidSortedImages();
}

}  // namespace dbgroup::random::test
