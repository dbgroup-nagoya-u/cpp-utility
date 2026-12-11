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
#include "dbgroup/random/ratio_selector.hpp"

// C++ standard libraries
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/random/splitmix64.hpp"

namespace dbgroup::random::test
{
/*############################################################################*
 * Global constants and types
 *############################################################################*/

/// @brief Operation types for testing.
enum OPType : uint8_t {
  kRead,
  kScan,
  kInsert,
  kUpdate,
  kDelete,
  kTotalNum,
};

/// @brief The number of samples for statistical tests.
constexpr size_t kSampleNum = 1'000'000;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Check selected candidates follow given ratios by using a chi-squared
 * test.
 *
 * The test fails if the statistic exceeds its mean by six standard deviations.
 */
template <class RandEngine>
void
CheckFrequencies(  //
    const RatioSelector<OPType>& selector,
    const std::array<double, kTotalNum>& ratios,
    RandEngine& g)
{
  std::array<size_t, kTotalNum> counts{};
  for (size_t i = 0; i < kSampleNum; ++i) {
    ++counts[selector(g)];
  }

  auto sum = 0.0;
  for (const auto ratio : ratios) {
    sum += ratio;
  }
  auto stat = 0.0;
  size_t df = 0;
  for (size_t i = 0; i < kTotalNum; ++i) {
    if (ratios[i] == 0.0) {
      EXPECT_EQ(counts[i], 0) << "type=" << i;  // zero ratios are never selected
      continue;
    }
    const auto expected = ratios[i] / sum * kSampleNum;
    const auto diff = static_cast<double>(counts[i]) - expected;
    stat += diff * diff / expected;
    ++df;
  }
  if (df <= 1) return;
  const auto dof = static_cast<double>(df - 1);
  EXPECT_LT(stat, dof + 6.0 * std::sqrt(2.0 * dof));
}

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST(RatioSelectorTest, InvalidRatiosThrowExceptions)
{
  using Selector = RatioSelector<OPType>;
  constexpr auto kInf = std::numeric_limits<double>::infinity();
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();

  EXPECT_THROW(Selector{{}}, std::runtime_error);
  EXPECT_THROW((Selector{{{kRead, 0.0}, {kScan, 0.0}}}), std::runtime_error);
  EXPECT_THROW((Selector{{{kRead, 1.0}, {kScan, -1.0}}}), std::runtime_error);
  EXPECT_THROW((Selector{{{kRead, 1.0}, {kScan, kInf}}}), std::runtime_error);
  EXPECT_THROW((Selector{{{kRead, 1.0}, {kScan, kNaN}}}), std::runtime_error);
}

TEST(RatioSelectorTest, CandidatesWithPositiveRatiosAreListed)
{
  const RatioSelector<OPType> selector{{{kRead, 0.5}, {kScan, 0.0}, {kUpdate, 0.5}}};
  const std::vector<OPType> expected{kRead, kUpdate};
  EXPECT_EQ(selector.GetCandidates(), expected);
}

TEST(RatioSelectorTest, SelectedCandidatesFollowRatios)
{
  SplitMix64 rand{kRandomSeed};

  // normalized and unnormalized ratios with zero ones
  const RatioSelector<OPType> normalized{
      {{kRead, 0.5}, {kScan, 0.05}, {kInsert, 0.0}, {kUpdate, 0.25}, {kDelete, 0.2}}};
  CheckFrequencies(normalized, {0.5, 0.05, 0.0, 0.25, 0.2}, rand);
  const RatioSelector<OPType> unnormalized{
      {{kRead, 50}, {kScan, 5}, {kInsert, 0}, {kUpdate, 25}, {kDelete, 20}}};
  CheckFrequencies(unnormalized, {50, 5, 0, 25, 20}, rand);

  // a rare candidate
  const RatioSelector<OPType> rare{{{kRead, 999}, {kDelete, 1}}};
  CheckFrequencies(rare, {999, 0, 0, 0, 1}, rand);

  // other random number generators
  std::mt19937_64 mt64{kRandomSeed};  // NOLINT(cert-msc32-c,cert-msc51-cpp)
  CheckFrequencies(normalized, {0.5, 0.05, 0.0, 0.25, 0.2}, mt64);
  std::mt19937 mt32{kRandomSeed};  // NOLINT(cert-msc32-c,cert-msc51-cpp)
  CheckFrequencies(normalized, {0.5, 0.05, 0.0, 0.25, 0.2}, mt32);
}

TEST(RatioSelectorTest, SingleCandidateIsAlwaysSelected)
{
  const RatioSelector<OPType> selector{{{kRead, 0.0}, {kInsert, 0.3}}};
  SplitMix64 rand{kRandomSeed};
  size_t mismatches = 0;
  for (size_t i = 0; i < kSampleNum; ++i) {
    mismatches += selector(rand) != kInsert;
  }
  EXPECT_EQ(mismatches, 0);
}

TEST(RatioSelectorTest, CandidatesAreAssignedToThreadsByRatios)
{
  constexpr size_t kThreadNum = 10;
  for (const auto& ratios : {std::vector<std::pair<OPType, double>>{{kRead, 0.3}, {kUpdate, 0.7}},
                             std::vector<std::pair<OPType, double>>{{kRead, 3}, {kUpdate, 7}}}) {
    const RatioSelector<OPType> selector{ratios};
    for (size_t i = 0; i < kThreadNum; ++i) {
      EXPECT_EQ(selector.SelectForThread(i, kThreadNum), i < 3 ? kRead : kUpdate) << "i=" << i;
    }
  }

  // every thread gets a candidate even if threads are fewer than candidates
  const RatioSelector<OPType> selector{{{kRead, 1}, {kScan, 1}, {kUpdate, 1}}};
  EXPECT_EQ(selector.SelectForThread(0, 1), kRead);
  EXPECT_EQ(selector.SelectForThread(0, 2), kRead);
  EXPECT_EQ(selector.SelectForThread(1, 2), kScan);
}

}  // namespace dbgroup::random::test
