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
#include "dbgroup/lock/component/queue_node_holder.hpp"

// C++ standard libraries
#include <atomic>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <thread>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock::component
{
/*############################################################################*
 * Global utilities
 *############################################################################*/

auto
ReserveID(                                                  //
    const std::span<std::atomic_uint64_t> bitmap) noexcept  //
    -> uint32_t
{
  constexpr size_t kBitNum = 64;
  constexpr uint64_t kFilledIDs = ~0UL;
  assert(std::has_single_bit(bitmap.size()));
  const auto mask = bitmap.size() - 1;

  // the hash is recomputed on each call because this function is a slow path
  for (auto pos = std::hash<std::thread::id>{}(std::this_thread::get_id()); true; ++pos) {
    pos &= mask;
    auto cur = bitmap[pos].load(kRelaxed);
    while (cur < kFilledIDs) {
      const auto cto = static_cast<size_t>(std::countr_one(cur));
      const auto flag = 1UL << cto;
      cur = bitmap[pos].fetch_or(flag, kAcquire);
      if ((cur & flag) == 0UL) return static_cast<uint32_t>(pos * kBitNum + cto);
      CPP_UTILITY_SPINLOCK_HINT
    }
  }
}

}  // namespace dbgroup::lock::component
