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
#include "dbgroup/random/permutation.hpp"

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <stdexcept>
#include <vector>

// local sources
#include "dbgroup/random/component/parallel.hpp"

namespace dbgroup::random
{
/*############################################################################*
 * Public utilities
 *############################################################################*/

template <class IntType>
auto
Permutation<IntType>::SortedImages(  //
    const size_t count,
    const size_t thread_num) const  //
    -> std::vector<IntType>
{
  using component::GetPartNum;
  using component::RunInParallel;

  if (thread_num == 0) throw std::invalid_argument{"The number of threads must be positive."};
  if (count > 0 && static_cast<uint64_t>(count - 1) > range_) {
    throw std::invalid_argument{"The count must not exceed the size of the range."};
  }

  // offsets from `min` keep their order in [`min`, `max`]
  const auto to_value = [this](const uint64_t x) {
    return static_cast<IntType>(static_cast<UInt>(min_) + static_cast<UInt>(x));
  };
  std::vector<IntType> out(count);
  const auto part_num = GetPartNum(count, thread_num);
  const auto for_each_id = [count, part_num](const size_t t, const auto& func) {
    for (auto id = count * t / part_num; id < count * (t + 1) / part_num; ++id) {
      func(id);
    }
  };

  if (count > 0 && static_cast<uint64_t>(count - 1) == range_) {
    // all the values are selected
    RunInParallel(part_num, [&](const size_t t) {
      for_each_id(t, [&](const size_t id) { out[id] = to_value(id); });
    });
    return out;
  }

  const auto word_num = static_cast<size_t>(range_ / kWordBits) + 1;
  if (word_num > count) {
    // a bitmap would be larger than the output, so sort permuted values
    RunInParallel(part_num, [&](const size_t t) {
      for_each_id(t, [&](const size_t id) { out[id] = to_value(Permute(id)); });
    });
    std::sort(out.begin(), out.end());
    return out;
  }

  // mark permuted values in a bitmap
  std::vector<uint64_t> bitmap(word_num);
  RunInParallel(part_num, [&](const size_t t) {
    for_each_id(t, [&](const size_t id) {
      const auto x = Permute(id);
      const auto bit = uint64_t{1} << (x % kWordBits);
      if (part_num == 1) {
        bitmap[x / kWordBits] |= bit;  // avoid atomic operations in a single thread
      } else {
        const std::atomic_ref<uint64_t> word{bitmap[x / kWordBits]};
        word.fetch_or(bit, std::memory_order_relaxed);
      }
    });
  });

  // count marked values in each part of the bitmap to compute output positions
  const auto word_part_num = GetPartNum(word_num, thread_num);
  std::vector<size_t> offsets(word_part_num + 1, 0);
  RunInParallel(word_part_num, [&](const size_t t) {
    size_t cnt = 0;
    for (auto i = word_num * t / word_part_num; i < word_num * (t + 1) / word_part_num; ++i) {
      cnt += static_cast<size_t>(std::popcount(bitmap[i]));
    }
    offsets[t + 1] = cnt;
  });
  std::partial_sum(offsets.begin(), offsets.end(), offsets.begin());

  // list marked values in ascending order
  RunInParallel(word_part_num, [&](const size_t t) {
    auto pos = offsets[t];
    for (auto i = word_num * t / word_part_num; i < word_num * (t + 1) / word_part_num; ++i) {
      for (auto word = bitmap[i]; word != 0; word &= word - 1) {
        out[pos++] = to_value((i * kWordBits) + static_cast<uint64_t>(std::countr_zero(word)));
      }
    }
  });
  return out;
}

/*############################################################################*
 * Explicit instantiation definitions
 *############################################################################*/

template class Permutation<uint32_t>;
template class Permutation<uint64_t>;
template class Permutation<int32_t>;
template class Permutation<int64_t>;

}  // namespace dbgroup::random
