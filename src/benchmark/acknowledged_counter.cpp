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
#include "dbgroup/benchmark/acknowledged_counter.hpp"

// C++ standard libraries
#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>

// local sources
#include "dbgroup/constants.hpp"

namespace dbgroup::benchmark
{
/*############################################################################*
 * Public constructors and assignment operators
 *############################################################################*/

AcknowledgedCounter::AcknowledgedCounter(  //
    const uint64_t init_count,
    const uint64_t max_count,
    const size_t thread_num,
    const uint64_t block_size,
    const std::chrono::nanoseconds sync_interval)
    : head_{init_count}
    , count_{init_count}
    , max_count_{max_count}
    , thread_num_{thread_num}
    , block_size_{block_size}
    , sync_interval_{sync_interval}
{
  if (max_count < init_count) [[unlikely]] {
    throw std::runtime_error{"The maximum count must not be less than the initial one."};
  }
  if (thread_num == 0) [[unlikely]] {
    throw std::runtime_error{"The number of threads must be positive."};
  }
  if (block_size == 0) [[unlikely]] {
    throw std::runtime_error{"The block size must be positive."};
  }

  slots_ = std::make_unique<Slot[]>(thread_num);
  for (size_t i = 0; i < thread_num; ++i) {
    slots_[i].cached_count = init_count;
  }
}

/*############################################################################*
 * Public APIs
 *############################################################################*/

void
AcknowledgedCounter::Synchronize() noexcept
{
  // read the head before threads' progress so that the progress of threads
  // reserving blocks below the head is visible (see `ReserveBlock`)
  auto count = std::min(head_.load(kAcquire), max_count_);
  for (size_t i = 0; i < thread_num_; ++i) {
    count = std::min(count, slots_[i].unacked.load(kAcquire));
  }

  // the count never decreases even if synchronization races
  auto cur = count_.load(kRelaxed);
  while (cur < count && !count_.compare_exchange_weak(cur, count, kRelease, kRelaxed)) {
    // continue until the count is updated by this or another thread
  }
}

/*############################################################################*
 * Internal utilities
 *############################################################################*/

auto
AcknowledgedCounter::ReserveBlock(  //
    Slot& slot)                     //
    -> bool
{
  auto head = head_.load(kRelaxed);
  if (head >= max_count_) return false;

  // publish a lower bound of the block before reserving it, and the release
  // semantics of `fetch_add` makes it visible to `Synchronize` that observes
  // the reserved block in `head_`
  slot.unacked.store(head, kRelaxed);
  head = head_.fetch_add(block_size_, kAcqRel);
  if (head >= max_count_) {
    slot.unacked.store(kNone, kRelease);
    return false;
  }

  slot.next = head;
  slot.end = head + std::min(block_size_, max_count_ - head);
  slot.unacked.store(head, kRelaxed);
  return true;
}

void
AcknowledgedCounter::Refresh(  //
    Slot& slot)
{
  const auto now = Clock_t::now();
  if (now - slot.last_refresh < sync_interval_) return;
  slot.last_refresh = now;

  // only one thread synchronizes the count in each interval
  const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch());
  auto last = last_sync_.load(kRelaxed);
  if (now_ns.count() - last >= sync_interval_.count()
      && last_sync_.compare_exchange_strong(last, now_ns.count(), kRelaxed, kRelaxed)) {
    Synchronize();
  }
  slot.cached_count = count_.load(kAcquire);
}

}  // namespace dbgroup::benchmark
