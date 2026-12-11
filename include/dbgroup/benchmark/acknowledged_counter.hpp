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

#ifndef CPP_UTILITY_DBGROUP_BENCHMARK_ACKNOWLEDGED_COUNTER_HPP_
#define CPP_UTILITY_DBGROUP_BENCHMARK_ACKNOWLEDGED_COUNTER_HPP_

// C++ standard libraries
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>

// local sources
#include "dbgroup/constants.hpp"

namespace dbgroup::benchmark
{
/**
 * @brief A class for issuing record IDs and counting acknowledged ones.
 *
 * This class issues sequential IDs to worker threads (e.g., for inserting new
 * records) and counts the IDs that have been acknowledged without gaps, that
 * is, the largest `n` such that all the IDs in [0, `n`) have been
 * acknowledged. Readers can safely choose records from [0, `n`).
 *
 * To avoid frequent accesses to shared cache lines, each thread reserves a
 * block of IDs at once, and the count is synchronized lazily (once per a given
 * interval). Thus, the count may be behind the actual one by about the number
 * of threads times the block size or by the synchronization interval.
 *
 * @note Each thread must call `Acknowledge` for each issued ID before issuing
 * the next one. A thread that stops issuing IDs halfway through its block
 * blocks the count, so all threads should issue IDs at similar rates.
 */
class AcknowledgedCounter
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Clock_t = ::std::chrono::steady_clock;

 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief The default number of IDs reserved by a thread at once.
  static constexpr uint64_t kDefaultBlockSize = 64;

  /// @brief The default interval for synchronizing the count.
  static constexpr std::chrono::milliseconds kDefaultSyncInterval{10};

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new counter.
   *
   * @param init_count The number of IDs that have been acknowledged initially
   * (i.e., IDs in [0, `init_count`) are treated as existing records).
   * @param max_count The upper bound of IDs to be issued (exclusive).
   * @param thread_num The number of worker threads.
   * @param block_size The number of IDs reserved by a thread at once.
   * @param sync_interval An interval for synchronizing the count.
   * @throw std::runtime_error if `max_count` is less than `init_count` or
   * `thread_num` or `block_size` is zero.
   */
  AcknowledgedCounter(  //
      uint64_t init_count,
      uint64_t max_count,
      size_t thread_num,
      uint64_t block_size = kDefaultBlockSize,
      std::chrono::nanoseconds sync_interval = kDefaultSyncInterval);

  AcknowledgedCounter(const AcknowledgedCounter&) = delete;
  AcknowledgedCounter(AcknowledgedCounter&&) = delete;

  auto operator=(const AcknowledgedCounter& obj) -> AcknowledgedCounter& = delete;
  auto operator=(AcknowledgedCounter&&) -> AcknowledgedCounter& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~AcknowledgedCounter() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Issue a new ID for a given thread.
   *
   * @param thread_id A thread ID in [0, `thread_num`).
   * @retval An ID in [`init_count`, `max_count`) if remaining.
   * @retval std::nullopt otherwise.
   * @note The returned ID must be acknowledged before issuing the next one.
   */
  [[nodiscard]]
  auto
  Issue(                       //
      const size_t thread_id)  //
      -> std::optional<uint64_t>
  {
    assert(thread_id < thread_num_);
    auto& slot = slots_[thread_id];
    assert(!slot.pending);  // the previous ID must be acknowledged

    if (slot.next == slot.end && !ReserveBlock(slot)) [[unlikely]] {
      return std::nullopt;
    }
    slot.pending = true;
    return slot.next++;
  }

  /**
   * @brief Acknowledge that a given thread has finished processing its ID.
   *
   * @param thread_id A thread ID in [0, `thread_num`).
   * @param id The ID returned by the last `Issue` call of the thread.
   */
  void
  Acknowledge(  //
      const size_t thread_id,
      [[maybe_unused]] const uint64_t id)
  {
    assert(thread_id < thread_num_);
    auto& slot = slots_[thread_id];
    assert(slot.pending && id + 1 == slot.next);

    slot.pending = false;
    slot.unacked.store(slot.next < slot.end ? slot.next : kNone, kRelease);
  }

  /**
   * @brief Get the count lazily for a given thread.
   *
   * This function returns a thread-local cache of the count and refreshes it
   * once per the synchronization interval, so it rarely accesses shared cache
   * lines.
   *
   * @param thread_id A thread ID in [0, `thread_num`).
   * @return The number of IDs acknowledged without gaps.
   */
  [[nodiscard]]
  auto
  GetCount(                    //
      const size_t thread_id)  //
      -> uint64_t
  {
    assert(thread_id < thread_num_);
    auto& slot = slots_[thread_id];
    if ((++slot.call_cnt & kCheckMask) == 0) [[unlikely]] {
      Refresh(slot);
    }
    return slot.cached_count;
  }

  /**
   * @return The latest synchronized count shared by all the threads.
   */
  [[nodiscard]]
  auto
  GetCount() const noexcept  //
      -> uint64_t
  {
    return count_.load(kAcquire);
  }

  /**
   * @brief Synchronize the count immediately.
   *
   * This function scans all the threads' progress, so it is intended to be
   * called rarely (e.g., at the end of a benchmark).
   */
  void Synchronize() noexcept;

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A sentinel value for indicating no unacknowledged IDs.
  static constexpr uint64_t kNone = std::numeric_limits<uint64_t>::max();

  /// @brief A bitmask for checking the clock once per 64 calls of `GetCount`.
  static constexpr uint64_t kCheckMask = 63;

  /// @brief A sentinel of the last synchronization time for indicating no
  /// synchronization, so that the first refresh always synchronizes the count.
  static constexpr int64_t kNeverSynchronized = 0;

  /*##########################################################################*
   * Internal classes
   *##########################################################################*/

  /**
   * @brief A struct for holding the progress of each thread.
   *
   * Only `unacked` is read by other threads, and the others are thread-local.
   */
  struct alignas(kCacheLineSize) Slot {
    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The smallest ID that this thread may acknowledge in the future.
    std::atomic<uint64_t> unacked{kNone};

    /// @brief The next ID to be issued in a reserved block.
    uint64_t next{};

    /// @brief The end of a reserved block (exclusive).
    uint64_t end{};

    /// @brief A thread-local cache of the count.
    uint64_t cached_count{};

    /// @brief The number of `GetCount` calls.
    uint64_t call_cnt{};

    /// @brief The last time when this thread refreshed its cache.
    Clock_t::time_point last_refresh{};

    /// @brief A flag for indicating an issued ID is not acknowledged.
    bool pending{};
  };

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @brief Reserve a new block of IDs for a given thread.
   *
   * @param slot The progress of a target thread.
   * @retval true if a new block is reserved.
   * @retval false if all the IDs have been issued.
   */
  auto ReserveBlock(  //
      Slot& slot)     //
      -> bool;

  /**
   * @brief Refresh a thread-local cache of the count if the interval elapsed.
   *
   * @param slot The progress of a target thread.
   */
  void Refresh(  //
      Slot& slot);

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  // Assume the use of lock-free atomics.
  static_assert(std::atomic<uint64_t>::is_always_lock_free);
  static_assert(std::atomic<int64_t>::is_always_lock_free);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The next ID to be reserved.
  alignas(kCacheLineSize) std::atomic<uint64_t> head_{};

  /// @brief The latest synchronized count.
  alignas(kCacheLineSize) std::atomic<uint64_t> count_{};

  /// @brief The last synchronization time in nanoseconds.
  std::atomic<int64_t> last_sync_{kNeverSynchronized};

  /// @brief The upper bound of IDs to be issued (exclusive).
  alignas(kCacheLineSize) uint64_t max_count_{};

  /// @brief The number of worker threads.
  size_t thread_num_{};

  /// @brief The number of IDs reserved by a thread at once.
  uint64_t block_size_{};

  /// @brief An interval for synchronizing the count.
  std::chrono::nanoseconds sync_interval_{};

  /// @brief The progress of each thread.
  std::unique_ptr<Slot[]> slots_{};
};

}  // namespace dbgroup::benchmark

#endif  // CPP_UTILITY_DBGROUP_BENCHMARK_ACKNOWLEDGED_COUNTER_HPP_
