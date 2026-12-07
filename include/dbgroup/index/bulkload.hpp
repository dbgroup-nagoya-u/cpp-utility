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

#ifndef CPP_UTILITY_DBGROUP_INDEX_BULKLOAD_HPP_
#define CPP_UTILITY_DBGROUP_INDEX_BULKLOAD_HPP_

// C++ standard libraries
#include <algorithm>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <exception>
#include <stdexcept>
#include <thread>
#include <vector>

// local sources
#include "dbgroup/index/binary_keys.hpp"
#include "dbgroup/index/utility.hpp"

namespace dbgroup::index::bulkload
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The default maximum number of entries assigned to each thread in
/// bulkloading.
constexpr size_t kDefaultEntriesPerThread = 5'000'000;

/*############################################################################*
 * Internal utilities
 *############################################################################*/

/**
 * @brief Throw `std::invalid_argument` with a given message.
 *
 * @param msg An error message.
 * @throws std::invalid_argument Always.
 * @note This function is not inlined so that callers keep only comparisons
 * and branches in their hot paths.
 */
[[noreturn]] [[gnu::cold]] [[gnu::noinline]] inline void
ThrowInvalidArgument(  //
    const char* msg)
{
  throw std::invalid_argument{msg};
}

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Check whether a given fill factor is in (0, 1].
 *
 * @param fill_factor The ratio of records to the capacity of nodes.
 * @throws std::invalid_argument if the fill factor is not in (0, 1].
 * @note Indexes may impose additional conditions on fill factors (e.g., a
 * lower bound to avoid merging nodes) by themselves.
 */
inline void
VerifyFillFactor(  //
    const double fill_factor)
{
  if (std::isnan(fill_factor) || fill_factor <= 0.0 || fill_factor > 1.0) [[unlikely]] {
    ThrowInvalidArgument("The fill factor must be in (0, 1].");
  }
}

/**
 * @brief Check whether a given number of entries for each thread is valid.
 *
 * @param entries_per_thread The maximum number of entries assigned to each
 * thread in bulkloading.
 * @throws std::invalid_argument if the number is zero.
 */
inline void
VerifyEntriesPerThread(  //
    const size_t entries_per_thread)
{
  if (entries_per_thread == 0) [[unlikely]] {
    ThrowInvalidArgument("The number of entries for each thread must be positive.");
  }
}

/**
 * @brief Compute the number of threads used for bulkloading.
 *
 * This function limits the given number of threads to those needed to assign
 * at most `entries_per_thread` entries to each thread.
 *
 * @param entry_num The number of entries.
 * @param thread_num The maximum number of threads.
 * @param entries_per_thread The maximum number of entries assigned to each
 * thread.
 * @return The number of threads (at least one).
 * @pre `entries_per_thread` must be positive (see `VerifyEntriesPerThread`).
 */
[[nodiscard]]
constexpr auto
GetThreadNum(  //
    const size_t entry_num,
    const size_t thread_num,
    const size_t entries_per_thread) noexcept  //
    -> size_t
{
  const auto max_th_num = (entry_num + entries_per_thread - 1) / entries_per_thread;
  return std::max(std::min(thread_num, max_th_num), size_t{1});
}

/**
 * @brief Run tasks with worker threads and the calling thread.
 *
 * This function runs `run(0)` with the calling thread and `run(1)`, ...,
 * `run(task_num - 1)` with worker threads, and then waits for all of them.
 *
 * @tparam Func A class of callable objects that receive task IDs.
 * @param task_num The number of tasks.
 * @param run A callable object that runs a task with a given ID.
 * @throws Any exception thrown by creating threads or running tasks. If
 * creating a thread fails, the calling thread does not run its task, and this
 * function rethrows the failure after the created threads finish. Otherwise,
 * this function rethrows the exception of the task with the smallest ID after
 * all the tasks finish.
 * @note `run` may be called concurrently, so it must be thread-safe.
 */
template <std::invocable<size_t> Func>
void
RunTasksInParallel(  //
    const size_t task_num,
    const Func& run)
{
  if (task_num <= 1) {
    if (task_num == 1) {
      run(size_t{0});
    }
    return;
  }

  std::vector<std::exception_ptr> errors(task_num);
  auto run_task = [&](const size_t id) {
    try {
      run(id);
    } catch (...) {
      errors[id] = std::current_exception();
    }
  };

  std::exception_ptr error{};
  std::vector<std::thread> workers{};
  try {
    workers.reserve(task_num - 1);
    for (size_t id = 1; id < task_num; ++id) {
      workers.emplace_back(run_task, id);
    }
  } catch (...) {
    error = std::current_exception();  // failed to create a thread
  }
  if (!error) {
    run_task(0);
  }

  for (auto&& worker : workers) {
    worker.join();
  }
  for (auto&& e : errors) {
    if (!error && e) {
      error = e;
    }
  }
  if (error) {
    std::rethrow_exception(error);
  }
}

/**
 * @brief Copy the binary representations of the keys in bulkload entries.
 *
 * This function converts each key by `ConvertToBinaryData` and verifies that
 * the converted keys are sorted in ascending order without duplicates.
 *
 * @tparam Entry A container of a key/payload pair.
 * @tparam Verifier A class of callable objects for verifying lengths.
 * @param entries All entries for bulkload.
 * @param verify_lengths A callable object that receives the lengths of a key
 * and a payload and throws an exception if they are invalid.
 * @return The copied binary keys.
 * @throws std::invalid_argument if the keys are not sorted without duplicates.
 * @throws Any exception thrown by `verify_lengths`.
 * @note `verify_lengths` must reject keys longer than `BinaryKeys::kMaxKeyLen`.
 */
template <class Entry, std::invocable<size_t, size_t> Verifier>
[[nodiscard]]
auto
CopyBinaryKeys(  //
    const std::vector<Entry>& entries,
    const Verifier& verify_lengths)  //
    -> BinaryKeys
{
  BinaryKeys keys{entries.size()};
  for (size_t i = 0; i < entries.size(); ++i) {
    const auto& [key, payload, key_len, pay_len] = ParseEntry(entries[i]);
    verify_lengths(key_len, pay_len);
    keys.Append(ConvertToBinaryData(key), key_len);
    if (i > 0 && !keys.IsLess(i - 1, i)) [[unlikely]] {
      ThrowInvalidArgument("Bulkload entries must be sorted without duplicates.");
    }
  }
  return keys;
}

}  // namespace dbgroup::index::bulkload

#endif  // CPP_UTILITY_DBGROUP_INDEX_BULKLOAD_HPP_
