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
#include <atomic>
#include <cassert>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <thread>
#include <vector>

// local sources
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
 * Global classes
 *############################################################################*/

/**
 * @brief A class for retaining the binary representations of keys.
 *
 * This class stores keys in a list of chunks, so it does not reallocate
 * existing keys. Each chunk is released when all of its keys are consumed
 * (see `Release`), which bounds the total memory usage during bulkloading.
 *
 * @note `Append` is not thread-safe. Once all the keys are appended, multiple
 * threads may call the other functions concurrently.
 */
class BinaryKeys
{
 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The size of each chunk (i.e., 1 MiB).
  static constexpr size_t kChunkSize = 1UL << 20UL;

  /// @brief The maximum length of keys.
  static constexpr size_t kMaxKeyLen = std::numeric_limits<uint16_t>::max();

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Create an empty container.
   *
   * @param key_num The expected number of keys.
   */
  explicit BinaryKeys(  //
      const size_t key_num = 0)
  {
    addrs_.reserve(key_num);
    lens_.reserve(key_num);
  }

  BinaryKeys(const BinaryKeys&) = delete;
  BinaryKeys(BinaryKeys&&) noexcept = default;

  auto operator=(const BinaryKeys&) -> BinaryKeys& = delete;
  auto operator=(BinaryKeys&&) noexcept -> BinaryKeys& = default;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the object.
   *
   */
  ~BinaryKeys() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Copy a given binary key into this container.
   *
   * @param key A binary key.
   * @param key_len The length of the key.
   * @pre `key_len` must not exceed `kMaxKeyLen`.
   */
  void
  Append(  //
      const void* key,
      const size_t key_len)
  {
    assert(key_len <= kMaxKeyLen);

    if (chunks_.empty() || chunk_used_ + key_len > kChunkSize) {
      // a key must not span chunks, so prepare a new chunk
      auto& chunk = chunks_.emplace_back(std::make_unique<Chunk>());
      chunk->data = std::make_unique_for_overwrite<uint8_t[]>(kChunkSize);
      chunk->first_key = addrs_.size();
      chunk_used_ = 0;
    }

    auto& chunk = *chunks_.back();
    auto* addr = chunk.data.get() + chunk_used_;
    if (key_len > 0) {  // an empty key may be null
      std::memcpy(addr, key, key_len);
    }
    chunk_used_ += key_len;
    chunk.remaining.fetch_add(1, std::memory_order_relaxed);
    addrs_.emplace_back(addr);
    lens_.emplace_back(static_cast<uint16_t>(key_len));
  }

  /**
   * @brief Mark a given key as consumed.
   *
   * If all the keys in a chunk are consumed, the chunk is released.
   *
   * @param pos The position of a key.
   * @pre Each key must be consumed at most once.
   * @note A consumed key must not be accessed anymore, including the other
   * keys in the same chunk if they are also consumed.
   */
  void
  Release(  //
      const size_t pos) noexcept
  {
    assert(pos < addrs_.size());

    // find the last chunk whose first key precedes the given position
    auto&& iter = std::upper_bound(
        chunks_.begin(), chunks_.end(), pos,
        [](const size_t p, const std::unique_ptr<Chunk>& c) { return p < c->first_key; });
    auto& chunk = **std::prev(iter);
    if (chunk.remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      chunk.data.reset();
    }
  }

  /**
   * @return The number of retained keys (including consumed ones).
   */
  [[nodiscard]]
  constexpr auto
  Size() const noexcept  //
      -> size_t
  {
    return addrs_.size();
  }

  /**
   * @param pos The position of a key.
   * @return The binary key at the position.
   */
  [[nodiscard]]
  constexpr auto
  Get(                                  //
      const size_t pos) const noexcept  //
      -> const uint8_t*
  {
    return addrs_[pos];
  }

  /**
   * @param pos The position of a key.
   * @return The length of the key at the position.
   */
  [[nodiscard]]
  constexpr auto
  GetLength(                            //
      const size_t pos) const noexcept  //
      -> size_t
  {
    return lens_[pos];
  }

  /**
   * @param lhs The position of a key.
   * @param rhs The position of another key.
   * @retval true if the left key is less than the right one.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  IsLess(  //
      const size_t lhs,
      const size_t rhs) const noexcept  //
      -> bool
  {
    const auto l_len = GetLength(lhs);
    const auto r_len = GetLength(rhs);
    const auto cmp = std::memcmp(Get(lhs), Get(rhs), std::min(l_len, r_len));
    return cmp < 0 || (cmp == 0 && l_len < r_len);
  }

  /**
   * @return The number of chunks that are not released yet.
   * @note This function must not be called concurrently with `Release`.
   */
  [[nodiscard]]
  auto
  CountRetainedChunks() const noexcept  //
      -> size_t
  {
    const auto num = std::ranges::count_if(  //
        chunks_, [](const auto& c) { return static_cast<bool>(c->data); });
    return static_cast<size_t>(num);
  }

 private:
  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  /**
   * @brief A chunk for retaining consecutive keys.
   *
   */
  struct Chunk {
    /// @brief A buffer for keys.
    std::unique_ptr<uint8_t[]> data;

    /// @brief The position of the first key in this chunk.
    size_t first_key{};

    /// @brief The number of keys that are not consumed yet.
    std::atomic_size_t remaining{};
  };

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // each key must fit into one chunk
  static_assert(kMaxKeyLen <= kChunkSize);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief Chunks for retaining keys.
  std::vector<std::unique_ptr<Chunk>> chunks_{};

  /// @brief The used size of the last chunk.
  size_t chunk_used_{};

  /// @brief The addresses of keys.
  std::vector<const uint8_t*> addrs_{};

  /// @brief The lengths of keys.
  std::vector<uint16_t> lens_{};
};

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
