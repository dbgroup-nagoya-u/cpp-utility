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

#ifndef CPP_UTILITY_DBGROUP_RANDOM_KEY_SELECTOR_HPP_
#define CPP_UTILITY_DBGROUP_RANDOM_KEY_SELECTOR_HPP_

// C++ standard libraries
#include <cassert>
#include <concepts>
#include <cstdint>
#include <optional>
#include <random>
#include <stdexcept>

// local sources
#include "dbgroup/random/permutation.hpp"
#include "dbgroup/random/splitmix64.hpp"
#include "dbgroup/random/zipf.hpp"

namespace dbgroup::random
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default skew parameter of Zipf distributions.
constexpr double kDefaultKeySkew = 1.0;

/*############################################################################*
 * Concepts
 *############################################################################*/

/**
 * @brief A concept for choosing keys from a static dataset (e.g., YCSB-A/B/C).
 *
 * A selector returns a position in [0, `key_num`) of a dataset, where all the
 * keys in the dataset have been loaded.
 *
 * @tparam T A target class.
 * @tparam RandEngine A random number generator.
 */
template <class T, class RandEngine = SplitMix64>
concept StaticKeySelectorClass = requires(const T& x, RandEngine& g) {
  { x(g) } -> std::same_as<uint64_t>;
};

/**
 * @brief A concept for choosing keys from a growing dataset (e.g., YCSB-D/E).
 *
 * A selector returns an ID in [0, `count`) of records ordered by their
 * insertion, where `count` is the current number of records (e.g., given by
 * `::dbgroup::benchmark::AcknowledgedCounter`).
 *
 * @tparam T A target class.
 * @tparam RandEngine A random number generator.
 */
template <class T, class RandEngine = SplitMix64>
concept GrowingKeySelectorClass = requires(const T& x, RandEngine& g, uint64_t count) {
  { x(g, count) } -> std::same_as<uint64_t>;
};

/*############################################################################*
 * Key selectors
 *############################################################################*/

/**
 * @brief A class for choosing keys uniformly.
 *
 * This class satisfies both `StaticKeySelectorClass` and
 * `GrowingKeySelectorClass`.
 */
class UniformKeySelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new selector.
   *
   * @param key_num The number of keys (i.e., the maximum count of records).
   * @throw std::runtime_error if `key_num` is zero.
   */
  constexpr explicit UniformKeySelector(  //
      const uint64_t key_num)
      : key_num_{key_num}
  {
    if (key_num == 0) [[unlikely]] {
      throw std::runtime_error{"The number of keys must be positive."};
    }
  }

  constexpr UniformKeySelector(const UniformKeySelector&) = default;
  constexpr UniformKeySelector(UniformKeySelector&&) noexcept = default;

  constexpr auto operator=(const UniformKeySelector& obj) -> UniformKeySelector& = default;
  constexpr auto operator=(UniformKeySelector&&) noexcept -> UniformKeySelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  constexpr ~UniformKeySelector() = default;

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param g A random number generator.
   * @return A position in [0, `key_num`).
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(               //
      RandEngine& g) const  //
      -> uint64_t
  {
    return (*this)(g, key_num_);
  }

  /**
   * @param g A random number generator.
   * @param count The current number of records in (0, `key_num`].
   * @return An ID in [0, `count`).
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(  //
      RandEngine& g,
      const uint64_t count) const  //
      -> uint64_t
  {
    assert(0 < count && count <= key_num_);
    // NOLINTNEXTLINE(misc-const-correctness): operator() is non-const
    std::uniform_int_distribution<uint64_t> uniform{0, count - 1};
    return uniform(g);
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of keys.
  uint64_t key_num_{};
};

/**
 * @brief A class for choosing keys according to Zipf's law with locality.
 *
 * This class maps the `r`-th popular key to the position `offset + r` (modulo
 * `key_num`), so popular keys are adjacent in a dataset. If a dataset is
 * sorted, popular keys are also adjacent in the key space. The offset is zero
 * by default (i.e., the head of a dataset is popular) or derived from a given
 * seed.
 *
 * This class satisfies only `StaticKeySelectorClass`.
 */
class ZipfianKeySelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new selector.
   *
   * @param key_num The number of keys.
   * @param alpha A skew parameter (zero means uniform distribution).
   * @param seed A random seed to decide the position of popular keys (popular
   * keys are at the head of a dataset if not given).
   * @throw std::runtime_error if `key_num` is zero.
   */
  explicit ZipfianKeySelector(  //
      const uint64_t key_num,
      const double alpha = kDefaultKeySkew,
      const std::optional<uint64_t> seed = std::nullopt)
      : key_num_{key_num}
      , zipf_{0, CheckKeyNum(key_num) - 1, alpha}
  {
    if (seed.has_value()) {
      offset_ = SplitMix64{*seed}() % key_num;
    }
  }

  ZipfianKeySelector(const ZipfianKeySelector&) = default;
  ZipfianKeySelector(ZipfianKeySelector&&) noexcept = default;

  auto operator=(const ZipfianKeySelector& obj) -> ZipfianKeySelector& = default;
  auto operator=(ZipfianKeySelector&&) noexcept -> ZipfianKeySelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ZipfianKeySelector() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The position of the most popular key.
   */
  [[nodiscard]]
  constexpr auto
  GetOffset() const noexcept  //
      -> uint64_t
  {
    return offset_;
  }

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param g A random number generator.
   * @return A position in [0, `key_num`).
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(               //
      RandEngine& g) const  //
      -> uint64_t
  {
    const auto pos = offset_ + zipf_(g);
    return pos < key_num_ ? pos : pos - key_num_;
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param key_num The number of keys.
   * @return The given number of keys.
   * @throw std::runtime_error if `key_num` is zero.
   */
  static auto
  CheckKeyNum(                 //
      const uint64_t key_num)  //
      -> uint64_t
  {
    if (key_num == 0) [[unlikely]] {
      throw std::runtime_error{"The number of keys must be positive."};
    }
    return key_num;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of keys.
  uint64_t key_num_{};

  /// @brief The position of the most popular key.
  uint64_t offset_{0};

  /// @brief A Zipf distribution for choosing popularity ranks.
  ApproxZipfDistribution<uint64_t> zipf_{};
};

/**
 * @brief A class for choosing keys according to Zipf's law without locality.
 *
 * This class scatters popularity ranks over [0, `key_num`) by using
 * `Permutation`, as the scrambled Zipfian distribution in YCSB does. For a
 * growing dataset, it fixes the domain to [0, `key_num`) and chooses again if
 * a chosen ID has not been inserted, so the popularity of each record does not
 * change as the dataset grows.
 *
 * This class satisfies both `StaticKeySelectorClass` and
 * `GrowingKeySelectorClass`.
 */
class ScrambledZipfianKeySelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new selector.
   *
   * @param key_num The number of keys (i.e., the maximum count of records).
   * @param alpha A skew parameter (zero means uniform distribution).
   * @param seed A random seed to scatter popularity ranks.
   * @throw std::runtime_error if `key_num` is zero.
   */
  explicit ScrambledZipfianKeySelector(  //
      const uint64_t key_num,
      const double alpha = kDefaultKeySkew,
      const uint64_t seed = 0)
      : key_num_{key_num}
      , zipf_{0, CheckKeyNum(key_num) - 1, alpha}
      , perm_{0, key_num - 1, seed}
  {
  }

  ScrambledZipfianKeySelector(const ScrambledZipfianKeySelector&) = default;
  ScrambledZipfianKeySelector(ScrambledZipfianKeySelector&&) noexcept = default;

  auto operator=(const ScrambledZipfianKeySelector& obj) -> ScrambledZipfianKeySelector& = default;
  auto operator=(ScrambledZipfianKeySelector&&) noexcept -> ScrambledZipfianKeySelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~ScrambledZipfianKeySelector() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The number of keys (i.e., the maximum count of records).
   */
  [[nodiscard]]
  constexpr auto
  GetKeyNum() const noexcept  //
      -> uint64_t
  {
    return key_num_;
  }

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param g A random number generator.
   * @return A position in [0, `key_num`).
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(               //
      RandEngine& g) const  //
      -> uint64_t
  {
    return perm_(zipf_(g));
  }

  /**
   * @param g A random number generator.
   * @param count The current number of records in (0, `key_num`].
   * @return An ID in [0, `count`).
   * @note The average number of trials is `key_num / count`.
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(  //
      RandEngine& g,
      const uint64_t count) const  //
      -> uint64_t
  {
    assert(0 < count && count <= key_num_);
    while (true) {
      if (const auto id = perm_(zipf_(g)); id < count) return id;
    }
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param key_num The number of keys.
   * @return The given number of keys.
   * @throw std::runtime_error if `key_num` is zero.
   */
  static auto
  CheckKeyNum(                 //
      const uint64_t key_num)  //
      -> uint64_t
  {
    if (key_num == 0) [[unlikely]] {
      throw std::runtime_error{"The number of keys must be positive."};
    }
    return key_num;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The number of keys.
  uint64_t key_num_{};

  /// @brief A Zipf distribution for choosing popularity ranks.
  ApproxZipfDistribution<uint64_t> zipf_{};

  /// @brief A permutation for scattering popularity ranks.
  Permutation<uint64_t> perm_{};
};

/**
 * @brief A class for choosing recently inserted records frequently.
 *
 * This class chooses the `r`-th latest record according to Zipf's law, as the
 * latest distribution in YCSB does. Truncating a Zipf distribution over
 * [0, `max_count`) to [0, `count`) yields the Zipf distribution over
 * [0, `count`), so this class gives an exact distribution for any count.
 *
 * This class satisfies only `GrowingKeySelectorClass`.
 */
class LatestKeySelector
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new selector.
   *
   * @param max_count The maximum count of records.
   * @param alpha A skew parameter (zero means uniform distribution).
   * @throw std::runtime_error if `max_count` is zero.
   */
  explicit LatestKeySelector(  //
      const uint64_t max_count,
      const double alpha = kDefaultKeySkew)
      : max_count_{max_count}
      , zipf_{0, CheckMaxCount(max_count) - 1, alpha}
  {
  }

  LatestKeySelector(const LatestKeySelector&) = default;
  LatestKeySelector(LatestKeySelector&&) noexcept = default;

  auto operator=(const LatestKeySelector& obj) -> LatestKeySelector& = default;
  auto operator=(LatestKeySelector&&) noexcept -> LatestKeySelector& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~LatestKeySelector() = default;

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The maximum count of records.
   */
  [[nodiscard]]
  constexpr auto
  GetMaxCount() const noexcept  //
      -> uint64_t
  {
    return max_count_;
  }

  /*##########################################################################*
   * Public utility operators
   *##########################################################################*/

  /**
   * @param g A random number generator.
   * @param count The current number of records in (0, `max_count`].
   * @return An ID in [0, `count`).
   */
  template <class RandEngine>
  [[nodiscard]]
  auto
  operator()(  //
      RandEngine& g,
      const uint64_t count) const  //
      -> uint64_t
  {
    assert(0 < count && count <= max_count_);
    while (true) {
      if (const auto rank = zipf_(g); rank < count) return count - 1 - rank;
    }
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param max_count The maximum count of records.
   * @return The given maximum count.
   * @throw std::runtime_error if `max_count` is zero.
   */
  static auto
  CheckMaxCount(                 //
      const uint64_t max_count)  //
      -> uint64_t
  {
    if (max_count == 0) [[unlikely]] {
      throw std::runtime_error{"The maximum count must be positive."};
    }
    return max_count;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The maximum count of records.
  uint64_t max_count_{};

  /// @brief A Zipf distribution for choosing recency ranks.
  ApproxZipfDistribution<uint64_t> zipf_{};
};

}  // namespace dbgroup::random

#endif  // CPP_UTILITY_DBGROUP_RANDOM_KEY_SELECTOR_HPP_
