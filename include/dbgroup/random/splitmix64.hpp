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

#ifndef CPP_UTILITY_DBGROUP_RANDOM_SPLITMIX64_HPP_
#define CPP_UTILITY_DBGROUP_RANDOM_SPLITMIX64_HPP_

// C++ standard libraries
#include <cstdint>
#include <limits>

namespace dbgroup::random
{
/**
 * @brief A pseudo-random number generator based on SplitMix64.
 *
 * This generator has only 64-bit state and is very fast, and its period (i.e.,
 * 2^64) is sufficient for generating workloads. This class satisfies
 * `std::uniform_random_bit_generator`, so it can be used with distributions in
 * the standard library and this library.
 *
 * [1] Guy L. Steele Jr. et al., "Fast splittable pseudorandom number
 * generators," OOPSLA, pp. 453-472, 2014.
 */
class SplitMix64
{
 public:
  /*##########################################################################*
   * Public type aliases
   *##########################################################################*/

  /// @brief The type of generated values.
  using result_type = uint64_t;

  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The increment of the state.
  static constexpr uint64_t kGoldenGamma = 0x9e3779b97f4a7c15ULL;

  /// @brief The first multiplier of the finalizer.
  static constexpr uint64_t kMul1 = 0xbf58476d1ce4e5b9ULL;

  /// @brief The second multiplier of the finalizer.
  static constexpr uint64_t kMul2 = 0x94d049bb133111ebULL;

  /// @brief The first shift amount of the finalizer.
  static constexpr uint64_t kShift1 = 30;

  /// @brief The second shift amount of the finalizer.
  static constexpr uint64_t kShift2 = 27;

  /// @brief The third shift amount of the finalizer.
  static constexpr uint64_t kShift3 = 31;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new generator with a given seed.
   *
   * @param seed A random seed.
   */
  constexpr explicit SplitMix64(  //
      const uint64_t seed = 0) noexcept
      : state_{seed}
  {
  }

  constexpr SplitMix64(const SplitMix64&) noexcept = default;
  constexpr SplitMix64(SplitMix64&&) noexcept = default;

  constexpr auto operator=(const SplitMix64& obj) noexcept -> SplitMix64& = default;
  constexpr auto operator=(SplitMix64&&) noexcept -> SplitMix64& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  constexpr ~SplitMix64() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The minimum value to be generated.
   */
  [[nodiscard]]
  static constexpr auto
  min() noexcept  // NOLINT(readability-identifier-naming): required by the standard
      -> result_type
  {
    return std::numeric_limits<result_type>::min();
  }

  /**
   * @return The maximum value to be generated.
   */
  [[nodiscard]]
  static constexpr auto
  max() noexcept  // NOLINT(readability-identifier-naming): required by the standard
      -> result_type
  {
    return std::numeric_limits<result_type>::max();
  }

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @return A pseudo-random value in [0, 2^64).
   */
  constexpr auto
  operator()() noexcept  //
      -> result_type
  {
    auto z = (state_ += kGoldenGamma);
    z = (z ^ (z >> kShift1)) * kMul1;
    z = (z ^ (z >> kShift2)) * kMul2;
    return z ^ (z >> kShift3);
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The internal state.
  uint64_t state_{0};
};

}  // namespace dbgroup::random

#endif  // CPP_UTILITY_DBGROUP_RANDOM_SPLITMIX64_HPP_
