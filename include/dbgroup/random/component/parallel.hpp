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

#ifndef CPP_UTILITY_DBGROUP_RANDOM_COMPONENT_PARALLEL_HPP_
#define CPP_UTILITY_DBGROUP_RANDOM_COMPONENT_PARALLEL_HPP_

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <future>
#include <vector>

namespace dbgroup::random::component
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The minimum number of items processed by each thread.
constexpr size_t kMinItemNumPerThread = 1UL << 16UL;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @param item_num The number of items.
 * @param thread_num The maximum number of threads.
 * @return The number of threads to process the items, where each thread
 * processes `kMinItemNumPerThread` or more items if there are two or more.
 */
constexpr auto
GetPartNum(  //
    const size_t item_num,
    const size_t thread_num)  //
    -> size_t
{
  return std::min(thread_num, std::max<size_t>(item_num / kMinItemNumPerThread, 1));
}

/**
 * @brief Run a function with each ID in [0, `thread_num`) in parallel.
 *
 * @tparam Func A class of functions to receive an ID.
 * @param thread_num The number of threads.
 * @param func A function to receive an ID.
 * @note The current thread runs the function with ID zero. This function
 * rethrows an exception thrown in another thread after all the threads finish.
 */
template <class Func>
void
RunInParallel(  //
    const size_t thread_num,
    const Func& func)
{
  std::vector<std::future<void>> futures{};
  futures.reserve(thread_num);
  for (size_t i = 1; i < thread_num; ++i) {
    futures.emplace_back(std::async(std::launch::async, func, i));
  }
  func(0);
  for (auto& f : futures) {
    f.get();
  }
}

}  // namespace dbgroup::random::component

#endif  // CPP_UTILITY_DBGROUP_RANDOM_COMPONENT_PARALLEL_HPP_
