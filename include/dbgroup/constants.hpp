/*
 * Copyright 2024 Database Group, Nagoya University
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

#ifndef CPP_UTILITY_DBGROUP_CONSTANTS_HPP_
#define CPP_UTILITY_DBGROUP_CONSTANTS_HPP_

// C++ standard libraries
#include <atomic>
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <new>
#include <type_traits>

namespace dbgroup
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief K (10^3)
constexpr size_t kK = 1E3;

/// @brief M (10^6)
constexpr size_t kM = 1E6;

/// @brief G (10^9)
constexpr size_t kG = 1E9;

/// @brief T (10^12)
constexpr size_t kT = 1E12;

/// @brief P (10^15)
constexpr size_t kP = 1E15;

/// @brief E (10^18)
constexpr size_t kE = 1E18;

/// @brief Ki (2^10)
constexpr size_t kKi = size_t{1} << 10U;

/// @brief Mi (2^20)
constexpr size_t kMi = size_t{1} << 20U;

/// @brief Gi (2^30)
constexpr size_t kGi = size_t{1} << 30U;

/// @brief Ti (2^40)
constexpr size_t kTi = size_t{1} << 40U;

/// @brief Pi (2^50)
constexpr size_t kPi = size_t{1} << 50U;

/// @brief Ei (2^60)
constexpr size_t kEi = size_t{1} << 60U;

/// @brief 2
constexpr size_t k2 = size_t{1} << 1U;

/// @brief 4
constexpr size_t k4 = size_t{1} << 2U;

/// @brief 8
constexpr size_t k8 = size_t{1} << 3U;

/// @brief 16
constexpr size_t k16 = size_t{1} << 4U;

/// @brief 32
constexpr size_t k32 = size_t{1} << 5U;

/// @brief 64
constexpr size_t k64 = size_t{1} << 6U;

/// @brief 128
constexpr size_t k128 = size_t{1} << 7U;

/// @brief 256
constexpr size_t k256 = size_t{1} << 8U;

/// @brief 512
constexpr size_t k512 = size_t{1} << 9U;

/// @brief 1,024
constexpr size_t k1Ki = kKi;

/// @brief 2,048
constexpr size_t k2Ki = 2 * kKi;

/// @brief 4,096
constexpr size_t k4Ki = 4 * kKi;

/// @brief 8,192
constexpr size_t k8Ki = 8 * kKi;

/// @brief 16,384
constexpr size_t k16Ki = 16 * kKi;

/// @brief 32,768
constexpr size_t k32Ki = 32 * kKi;

/// @brief 65,536
constexpr size_t k64Ki = 64 * kKi;

/// @brief 131,072
constexpr size_t k128Ki = 128 * kKi;

/// @brief 262,144
constexpr size_t k256Ki = 256 * kKi;

/// @brief 524,288
constexpr size_t k512Ki = 512 * kKi;

/// @brief An alias of the sequential-consistency memory order.
constexpr std::memory_order kSeqCst = std::memory_order_seq_cst;

/// @brief An alias of the acquire&release memory order.
constexpr std::memory_order kAcqRel = std::memory_order_acq_rel;

/// @brief An alias of the acquire memory order.
constexpr std::memory_order kAcquire = std::memory_order_acquire;

/// @brief An alias of the release memory order.
constexpr std::memory_order kRelease = std::memory_order_release;

/// @brief An alias of the relaxed memory order.
constexpr std::memory_order kRelaxed = std::memory_order_relaxed;

/*############################################################################*
 * Global tuning parameters
 *############################################################################*/

/// @brief The size of words.
constexpr size_t kWordSize = static_cast<size_t>(DBGROUP_WORD_SIZE);

/// @brief The expected cache-line size.
constexpr size_t kCacheLineSize = static_cast<size_t>(DBGROUP_CACHE_LINE_SIZE);

/// @brief The expected virtual page size.
constexpr size_t kVMPageSize = static_cast<size_t>(DBGROUP_VIRTUAL_PAGE_SIZE);
static_assert(std::has_single_bit(kVMPageSize), "The virtual page size must be a power of two.");

/// @brief The number of logical cores.
constexpr size_t kLogicalCoreNum = static_cast<size_t>(DBGROUP_LOGICAL_CORE_NUM);

/// @brief The maximum number of threads given at compile time.
constexpr size_t kDefaultMaxThreadNum = static_cast<size_t>(DBGROUP_MAX_THREAD_NUM);

/// @brief The capacity of threads used in a process (the virtual page size, or
/// a multiple of it that covers the maximum number of threads).
constexpr size_t kMaxThreadCapacity =
    (kDefaultMaxThreadNum <= kVMPageSize)
        ? kVMPageSize
        : (kDefaultMaxThreadNum + kVMPageSize - 1) & ~(kVMPageSize - 1);

/*############################################################################*
 * Global utilities for constants
 *############################################################################*/

/**
 * @param size A target page size.
 * @return The alignment size that fits in virtual pages.
 * @note The alignment is the smallest power of two that is not less than
 * `size` (one for zero) and does not exceed the virtual page size.
 */
constexpr auto
GetAlignValOnVirtualPages(       //
    const size_t size) noexcept  //
    -> std::align_val_t
{
  return static_cast<std::align_val_t>(size < kVMPageSize ? std::bit_ceil(size) : kVMPageSize);
}

/**
 * @param addr A target address or size.
 * @return The aligned address on virtual pages.
 * @note The addresss may be rounded down for alignment.
 */
constexpr auto
FloorOnVirtualPages(               //
    const uint64_t addr) noexcept  //
    -> uint64_t
{
  return addr & ~(kVMPageSize - 1);
}

/**
 * @param addr A target address or size.
 * @return The aligned address on virtual pages.
 * @note The addresss may be rounded up for alignment.
 */
constexpr auto
CeilOnVirtualPages(                //
    const uint64_t addr) noexcept  //
    -> uint64_t
{
  constexpr auto kFillBits = kVMPageSize - 1;
  return (addr + kFillBits) & ~kFillBits;
}

/**
 * @brief Shift a memory address by a byte offset.
 *
 * @tparam T An integral type.
 * @param addr An original address.
 * @param offset An offset in bytes.
 * @return A shifted address.
 */
template <std::integral T>
constexpr auto
ShiftAddr(  //
    void* const addr,
    const T offset) noexcept  //
    -> void*
{
  return static_cast<std::byte*>(addr) + offset;
}

/**
 * @brief Shift a read-only memory address by a byte offset.
 *
 * @tparam T An integral type.
 * @param addr An original address.
 * @param offset An offset in bytes.
 * @return A shifted read-only address.
 */
template <std::integral T>
constexpr auto
ShiftAddr(  //
    const void* const addr,
    const T offset) noexcept  //
    -> const void*
{
  return static_cast<const std::byte*>(addr) + offset;
}

/**
 * @tparam T1 Unsigned integers or pointers.
 * @tparam T2 Unsigned integers or pointers.
 * @param base A base address.
 * @param rel A destination address.
 * @return The offset between `base` and `rel` (`rel` - `base`).
 */
template <class T1, class T2>
constexpr auto
GetOffsetBetween(  //
    const T1 base,
    const T2 rel) noexcept  //
    -> int64_t
{
  static_assert(                                              //
      std::is_same_v<T1, uint64_t> || std::is_pointer_v<T1>,  //
      "The first argument must be address values or pointers.");
  static_assert(                                              //
      std::is_same_v<T2, uint64_t> || std::is_pointer_v<T2>,  //
      "The second argument must be address values or pointers.");

  return std::bit_cast<std::int64_t>(rel) - std::bit_cast<std::int64_t>(base);
}

}  // namespace dbgroup

#endif  // CPP_UTILITY_DBGROUP_CONSTANTS_HPP_
