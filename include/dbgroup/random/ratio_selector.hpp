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

#ifndef CPP_UTILITY_DBGROUP_RANDOM_RATIO_SELECTOR_HPP_
#define CPP_UTILITY_DBGROUP_RANDOM_RATIO_SELECTOR_HPP_

// C++ standard libraries
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <utility>
#include <vector>

namespace dbgroup::random
{
/**
 * @brief A class for selecting candidates (e.g., operation types) according to
 * given ratios.
 *
 * Ratios do not need to be normalized (e.g., {50, 50} is equivalent to {0.5,
 * 0.5}), and candidates with zero ratios are never selected. This class does
 * not have mutable state, so threads can share a selector and use their own
 * random number generators.
 *
 * @tparam T A class of candidates.
 */
template <class T>
class RatioSelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new selector.
   *
   * @param ratios Pairs of candidates and their ratios.
   * @throw std::runtime_error if a ratio is negative or not finite, or no
   * candidates have positive ratios.
   */
  explicit RatioSelector(  //
      const std::vector<std::pair<T, double>>& ratios)
  {
    auto sum = 0.0;
    for (const auto& [candidate, ratio] : ratios) {
      if (!std::isfinite(ratio) || ratio < 0.0) [[unlikely]] {
        throw std::runtime_error{"Each ratio must be a non-negative finite value."};
      }
      if (ratio == 0.0) continue;  // never select candidates with zero ratios
      sum += ratio;
      candidates_.emplace_back(candidate);
      cum_ratios_.emplace_back(sum);
    }
    if (candidates_.empty()) [[unlikely]] {
      throw std::runtime_error{"At least one candidate must have a positive ratio."};
    }

    // normalize the cumulative ratios and convert them into thresholds
    thresholds_.reserve(cum_ratios_.size());
    for (auto& cum : cum_ratios_) {
      cum /= sum;
      thresholds_.emplace_back(ToThreshold(cum));
    }
  }

  RatioSelector(const RatioSelector&) = default;
  RatioSelector(RatioSelector&&) noexcept = default;

  auto operator=(const RatioSelector& obj) -> RatioSelector& = default;
  auto operator=(RatioSelector&&) noexcept -> RatioSelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~RatioSelector() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The candidates that may be selected (i.e., with positive ratios).
   */
  [[nodiscard]]
  auto
  GetCandidates() const noexcept  //
      -> const std::vector<T>&
  {
    return candidates_;
  }

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param g A random number generator.
   * @return A candidate selected according to the ratios.
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(               //
      RandEngine& g) const  //
      -> T
  {
    // this returns raw values for generators covering all the 64-bit integers
    // NOLINTNEXTLINE(misc-const-correctness): operator() is non-const
    std::uniform_int_distribution<uint64_t> uniform{};
    const auto val = uniform(g);
    const auto last = candidates_.size() - 1;
    for (size_t i = 0; i < last; ++i) {
      if (val < thresholds_[i]) return candidates_[i];
    }
    return candidates_[last];
  }

  /**
   * @brief Select a candidate for a thread deterministically.
   *
   * This function assigns candidates to threads according to the ratios (e.g.,
   * with ratios {1, 3} and four threads, thread 0 gets the first candidate and
   * the others get the second one).
   *
   * @param thread_id A thread ID in [0, `thread_num`).
   * @param thread_num The number of threads.
   * @return The candidate assigned to the thread.
   */
  [[nodiscard]]
  auto
  SelectForThread(  //
      const size_t thread_id,
      const size_t thread_num) const  //
      -> T
  {
    assert(thread_id < thread_num);
    const auto pos = static_cast<double>(thread_id) / static_cast<double>(thread_num);
    const auto last = candidates_.size() - 1;
    for (size_t i = 0; i < last; ++i) {
      if (pos < cum_ratios_[i]) return candidates_[i];
    }
    return candidates_[last];
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief 2^64 for converting probabilities into 64-bit thresholds.
  static constexpr double kTwoTo64 = 18446744073709551616.0;

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param cum A cumulative probability in [0, 1].
   * @return The corresponding threshold in [0, 2^64).
   */
  static auto
  ToThreshold(           //
      const double cum)  //
      -> uint64_t
  {
    const auto val = cum * kTwoTo64;
    if (val >= kTwoTo64) return std::numeric_limits<uint64_t>::max();
    return static_cast<uint64_t>(val);
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Candidates with positive ratios.
  std::vector<T> candidates_{};

  /// @brief The normalized cumulative ratios of candidates.
  std::vector<double> cum_ratios_{};

  /// @brief Thresholds for selecting candidates by 64-bit random values.
  std::vector<uint64_t> thresholds_{};
};

}  // namespace dbgroup::random

#endif  // CPP_UTILITY_DBGROUP_RANDOM_RATIO_SELECTOR_HPP_
