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

#ifndef CPP_UTILITY_DBGROUP_RANDOM_KEY_SPACE_HPP_
#define CPP_UTILITY_DBGROUP_RANDOM_KEY_SPACE_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>
#include <limits>
#include <span>
#include <vector>

namespace dbgroup::random
{
/*############################################################################*
 * Parameters of key spaces
 *############################################################################*/

/**
 * @brief A normal distribution as a component of Gaussian mixtures.
 */
struct GaussianComponent {
  /// @brief The mean of keys.
  double mean{};

  /// @brief The standard deviation of keys (positive).
  double stddev{1.0};

  /// @brief The relative weight of this component (positive).
  double weight{1.0};
};

/*############################################################################*
 * Generators of key spaces
 *############################################################################*/

/**
 * @brief Generate unique keys uniformly distributed within [`min`, `max`].
 *
 * @param key_num The number of keys.
 * @param seed A random seed.
 * @param min The minimum key.
 * @param max The maximum key.
 * @param thread_num The number of threads (one by default).
 * @return Sorted unique keys.
 * @throw std::invalid_argument if `max` is less than `min`, [`min`, `max`] has
 * fewer than `key_num` integers, or `thread_num` is zero.
 * @note This function uses only integer arithmetic, so it generates the same
 * keys on any platform and with any number of threads. If `key_num` is more
 * than half the size of the range, this function selects keys by scanning the
 * range in a single thread.
 */
auto GenerateUniformKeys(  //
    size_t key_num,
    uint64_t seed,
    uint64_t min = 0,
    uint64_t max = std::numeric_limits<uint64_t>::max(),
    size_t thread_num = 1)  //
    -> std::vector<uint64_t>;

/**
 * @brief Generate unique keys according to a lognormal distribution.
 *
 * Each key is `floor(scale * exp(mu + sigma * z))` for a standard normal
 * variable `z`, where values out of the range of `uint64_t` are sampled again.
 *
 * @param key_num The number of keys.
 * @param seed A random seed.
 * @param mu The mean of the logarithm of keys (before scaling).
 * @param sigma The standard deviation of the logarithm of keys (positive).
 * @param scale A multiplier of keys (positive).
 * @param thread_num The number of threads (one by default).
 * @return Sorted unique keys.
 * @throw std::invalid_argument if any parameter is invalid or `thread_num` is
 * zero.
 * @throw std::runtime_error if the distribution cannot provide `key_num` unique
 * keys (e.g., too small `sigma` or `scale`).
 * @note Keys do not depend on the number of threads, but depend on math
 * functions (e.g., `std::exp`), which may differ in the last bits between
 * platforms.
 */
auto GenerateLogNormalKeys(  //
    size_t key_num,
    uint64_t seed,
    double mu,
    double sigma,
    double scale,
    size_t thread_num = 1)  //
    -> std::vector<uint64_t>;

/**
 * @brief Generate unique keys distributed according to a Gaussian mixture.
 *
 * Each key is `floor(x)` for a value `x` drawn from a component chosen with
 * probability proportional to its weight, where values out of the range of
 * `uint64_t` are sampled again.
 *
 * @param key_num The number of keys.
 * @param seed A random seed.
 * @param components Normal distributions in the mixture.
 * @param thread_num The number of threads (one by default).
 * @return Sorted unique keys.
 * @throw std::invalid_argument if `components` is empty, any parameter is
 * invalid, or `thread_num` is zero.
 * @throw std::runtime_error if the distribution cannot provide `key_num` unique
 * keys (e.g., too small standard deviations).
 * @note Keys do not depend on the number of threads, but depend on math
 * functions (e.g., `std::log`), which may differ in the last bits between
 * platforms.
 */
auto GenerateGaussianMixtureKeys(  //
    size_t key_num,
    uint64_t seed,
    std::span<const GaussianComponent> components,
    size_t thread_num = 1)  //
    -> std::vector<uint64_t>;

}  // namespace dbgroup::random

#endif  // CPP_UTILITY_DBGROUP_RANDOM_KEY_SPACE_HPP_
