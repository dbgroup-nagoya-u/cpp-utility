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

#ifndef CPP_UTILITY_DBGROUP_INDEX_BINARY_KEYS_HPP_
#define CPP_UTILITY_DBGROUP_INDEX_BINARY_KEYS_HPP_

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <vector>

namespace dbgroup::index
{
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

}  // namespace dbgroup::index

#endif  // CPP_UTILITY_DBGROUP_INDEX_BINARY_KEYS_HPP_
