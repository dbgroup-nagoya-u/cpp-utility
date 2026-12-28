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

#ifndef CPP_UTILITY_DBGROUP_INDEX_UTILITY_HPP_
#define CPP_UTILITY_DBGROUP_INDEX_UTILITY_HPP_

// C++ standard libraries
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>

namespace dbgroup::index
{
/*############################################################################*
 * Global types
 *############################################################################*/

/**
 * @brief Compare binary keys as CString. The end of every key must be '\\0'.
 *
 * @note A null pointer is regarded as the smallest key (i.e., less than any
 * string including an empty one).
 */
struct CompareAsCString {
  /**
   * @param lhs A left-hand side instance.
   * @param rhs A right-hand side instance.
   * @retval true if `lhs < rhs`.
   * @retval false otherwise.
   */
  auto
  operator()(  //
      const void* const lhs,
      const void* const rhs) const noexcept  //
      -> bool
  {
    if (!rhs) return false;
    if (!lhs) return true;
    return std::strcmp(static_cast<const char*>(lhs), static_cast<const char*>(rhs)) < 0;
  }

  /**
   * @param lhs A left-hand side key.
   * @param lhs_len The length of the left-hand side key (including a null character).
   * @param rhs A right-hand side key (serialized in an index).
   * @param rhs_len The length of the right-hand side key (including a null character).
   * @retval A negative value if `lhs < rhs`.
   * @retval Zero if `lhs == rhs`.
   * @retval A positive value if `lhs > rhs`.
   * @see InPlaceComparable
   */
  [[nodiscard]]
  static auto
  CompareInPlace(  //
      const void* const lhs,
      const size_t lhs_len,
      const void* const rhs,
      const size_t rhs_len) noexcept  //
      -> int
  {
    if (!lhs) return -1;
    return std::strncmp(static_cast<const char*>(lhs), static_cast<const char*>(rhs),
                        std::min(lhs_len, rhs_len));
  }
};

/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief A flag for indicating closed intervals
constexpr bool kClosed = true;

/// @brief A flag for indicating open intervals
constexpr bool kOpen = false;

/// @brief A bit mask for extracting insert/delete versions.
constexpr uint32_t kInsDelMask = 0xFFFF'F000U;

/// @brief A bit mask for extracting SMO versions.
constexpr uint32_t kSMOMask = 0xFFC0'0000U;

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @tparam T a target class.
 * @retval true if a target class represents variable-length data.
 * @retval false otherwise.
 * @note By default, this function treats only the `std::byte *` as variable
 * length data. You need to specialize this function to add another variable
 * length type.
 */
template <class T>
constexpr auto
IsVarLenData() noexcept  //
    -> bool
{
  return std::is_same_v<T, std::byte*>;
}

/**
 * @tparam Key A key class.
 * @retval true always.
 * @note This function causes a compile error if keys require alignment because
 * serialized keys may be unaligned.
 */
template <class Key>
constexpr auto
AssertNoAlignmentRequired() noexcept  //
    -> bool
{
  static_assert(  //
      alignof(std::remove_pointer_t<Key>) == 1,
      "Keys compared in place must not require alignment (i.e., alignof must be one).");
  return true;
}

/*############################################################################*
 * Global concepts
 *############################################################################*/

/**
 * @brief A comparator that can compare a key with one serialized in an index
 * without copying the latter.
 *
 * Indexes copy serialized keys into aligned buffers and then use `operator()`
 * by default. If a comparator has the following function, indexes can call it
 * with the address of a serialized key (`index_key`) instead:
 *
 * `CompareInPlace(key, key_len, index_key, index_key_len)`
 *
 * This function returns a negative value, zero, or a positive value if `key` is
 * less than, equal to, or greater than the serialized key, respectively.
 *
 * `CompareInPlace` must satisfy the following requirements, which compilers
 * cannot check:
 *
 * - The order of keys is the same as that of `operator()`.
 * - `index_key` may be corrupted by concurrent writes, so only the first
 *   `index_key_len` bytes can be read regardless of their contents. Indexes
 *   discard the results of comparing corrupted keys.
 *
 * @tparam Comp A comparator class.
 * @tparam Key A key class.
 */
template <class Comp, class Key>
concept InPlaceComparable =
    (IsVarLenData<Key>() || !std::is_pointer_v<Key>)
    && requires(const Comp& comp, const Key& key, const void* index_key, size_t len) {
         { comp.CompareInPlace(key, len, index_key, len) } noexcept -> std::same_as<int>;
       } && AssertNoAlignmentRequired<Key>();

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @tparam T A target class.
 * @retval true if a target class is trivially copyable.
 * @retval false otherwise.
 */
template <class T>
constexpr auto
IsTriviallyCopyable() noexcept  //
    -> bool
{
  using Target = std::conditional_t<IsVarLenData<T>(), std::remove_pointer_t<T>, T>;
  return std::is_trivially_copyable_v<Target>;
}

/**
 * @tparam Comp A comparator class.
 * @tparam T A target class.
 * @param lhs A left-hand side instance.
 * @param rhs A right-hand side instance.
 * @retval true if given instances are equivalent.
 * @retval false otherwise.
 */
template <class Comp, class T>
constexpr auto
IsEqual(  //
    const T& lhs,
    const T& rhs) noexcept(noexcept(Comp{}(lhs, rhs)))  //
    -> bool
{
  return !Comp{}(lhs, rhs) && !Comp{}(rhs, lhs);
}

/**
 * @tparam T A target class.
 * @param obj A target instance.
 * @return The address of a given instance for `std::memcpy` or `std::memcmp`.
 */
template <class T>
constexpr auto
GetSrcAddr(                 //
    const T& obj) noexcept  //
    -> std::conditional_t<IsVarLenData<T>(), const std::remove_pointer_t<T>*, const T*>
{
  if constexpr (IsVarLenData<T>()) {
    return obj;
  } else {
    return &obj;
  }
}

/**
 * @brief Parse an entry for bulkload.
 *
 * @tparam Entry std::pair or std::tuple for storing entries.
 * @param entry A bulkload entry.
 * @retval 1st: A reference to a target key in the entry.
 * @retval 2nd: A reference to a target payload in the entry.
 * @retval 3rd: The length of a target key.
 * @retval 4th: The length of a target payload.
 * @note The returned references are valid while the given entry is alive, so
 * this function cannot be called with temporary entries.
 */
template <class Entry>
constexpr auto
ParseEntry(                       //
    const Entry& entry) noexcept  //
    -> std::tuple<const std::tuple_element_t<0, Entry>&,
                  const std::tuple_element_t<1, Entry>&,
                  size_t,
                  size_t>
{
  using Key = std::tuple_element_t<0, Entry>;
  using Payload = std::tuple_element_t<1, Entry>;

  constexpr auto kTupleSize = std::tuple_size_v<Entry>;
  static_assert(2 <= kTupleSize && kTupleSize <= 4);

  if constexpr (kTupleSize == 4) {
    const auto& [key, payload, key_len, pay_len] = entry;
    return {key, payload, key_len, pay_len};
  } else if constexpr (kTupleSize == 3) {
    const auto& [key, payload, key_len] = entry;
    return {key, payload, key_len, sizeof(Payload)};  // NOLINT(bugprone-sizeof-expression)
  } else {
    const auto& [key, payload] = entry;
    return {key, payload, sizeof(Key), sizeof(Payload)};  // NOLINT(bugprone-sizeof-expression)
  }
}

template <class Entry>
void ParseEntry(const Entry&&) = delete;  // avoid dangling references

/**
 * @brief Parse and extract a key from an entry for bulkload.
 *
 * @tparam Entry std::pair or std::tuple for containing entries.
 * @param entry A bulkload entry.
 * @retval 1st: A reference to a target key in the entry.
 * @retval 2nd: The length of a target key.
 * @note The returned reference is valid while the given entry is alive, so
 * this function cannot be called with temporary entries.
 */
template <class Entry>
constexpr auto
ParseKey(                         //
    const Entry& entry) noexcept  //
    -> std::pair<const std::tuple_element_t<0, Entry>&, size_t>
{
  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  return {key, key_len};
}

template <class Entry>
void ParseKey(const Entry&&) = delete;  // avoid dangling references

/**
 * @brief Parse and extract a payload from an entry for bulkload.
 *
 * @tparam Entry std::pair or std::tuple for storing entries.
 * @param entry A bulkload entry.
 * @retval 1st: A reference to a target payload in the entry.
 * @retval 2nd: The length of a target payload.
 * @note The returned reference is valid while the given entry is alive, so
 * this function cannot be called with temporary entries.
 */
template <class Entry>
constexpr auto
ParsePayload(                     //
    const Entry& entry) noexcept  //
    -> std::pair<const std::tuple_element_t<1, Entry>&, size_t>
{
  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  return {payload, pay_len};
}

template <class Entry>
void ParsePayload(const Entry&&) = delete;  // avoid dangling references

/**
 * @brief Increment a version value using a given bitmask.
 *
 * @tparam kMask A bitmask for extracting a target version.
 * @tparam XGuard A class for representing an exclusive-lock guard.
 * @param x_grd An exclusive-lock guard.
 */
template <uint32_t kMask, class XGuard>
constexpr void
VerIncrement(  //
    XGuard& x_grd) noexcept
{
  constexpr uint32_t kUnit = ~kMask + 1U;
  static_assert(           //
      kMask + kUnit == 0,  //
      "A bit mask must be a contiguous sequence of leftmost bits.");

  x_grd.SetVersion((x_grd.GetVersion() & kMask) + kUnit);
}

/**
 * @tparam kMask A bitmask for extracting a target version.
 * @tparam Ver1 A class for representing a versioned guard or `uint32_t`.
 * @tparam Ver2 A class for representing a versioned guard or `uint32_t`.
 * @param rhs A versioned guard or a version value.
 * @param lhs A versioned guard or a version value.
 * @retval true if the given guards (or versions) have different version bits
 * in the mask.
 * @retval false otherwise.
 * @note Version values are useful for retaining old versions because some
 * guards overwrite their versions when verification or locking fails.
 */
template <uint32_t kMask, class Ver1, class Ver2>
constexpr auto
VerNE(  //
    const Ver1& rhs,
    const Ver2& lhs) noexcept  //
    -> bool
{
  static_assert(                 //
      kMask + ~kMask + 1U == 0,  //
      "A bit mask must be a contiguous sequence of leftmost bits.");

  constexpr auto kGetVersion = []<class T>(const T& ver) noexcept -> uint32_t {
    if constexpr (std::is_same_v<T, uint32_t>) {
      return ver;
    } else {
      return ver.GetVersion();
    }
  };
  return (kGetVersion(rhs) ^ kGetVersion(lhs)) & kMask;
}

/**
 * @tparam kMask A bitmask for extracting a target version.
 * @tparam Ver1 A class for representing a versioned guard or `uint32_t`.
 * @tparam Ver2 A class for representing a versioned guard or `uint32_t`.
 * @param rhs A versioned guard or a version value.
 * @param lhs A versioned guard or a version value.
 * @retval true if the given guards (or versions) have the same version bits in
 * the mask.
 * @retval false otherwise.
 * @note Version values are useful for retaining old versions because some
 * guards overwrite their versions when verification or locking fails.
 */
template <uint32_t kMask, class Ver1, class Ver2>
constexpr auto
VerEQ(  //
    const Ver1& rhs,
    const Ver2& lhs) noexcept  //
    -> bool
{
  return !VerNE<kMask>(rhs, lhs);
}

/**
 * @tparam UInt Unsigned integer types.
 * @param v An unsigned integer value.
 * @return A byte swapped value.
 */
template <std::unsigned_integral UInt>
constexpr auto
ByteSwap(             //
    UInt v) noexcept  //
    -> UInt
{
  if constexpr (sizeof(UInt) == 1) {
    return v;
  } else if constexpr (sizeof(UInt) == 2) {
    return static_cast<UInt>(__builtin_bswap16(v));
  } else if constexpr (sizeof(UInt) == 4) {
    return static_cast<UInt>(__builtin_bswap32(v));
  } else {
    static_assert(sizeof(UInt) == 8, "An unexpected size of integers has been given.");
    return static_cast<UInt>(__builtin_bswap64(v));
  }
}

/**
 * @tparam UInt Unsigned integer types.
 * @brief A value with only the most significant bit set.
 */
template <class UInt>
constexpr UInt kSignBit = static_cast<UInt>(UInt{1} << (8U * sizeof(UInt) - 1U));

/**
 * @tparam T A target type.
 * @retval true if a target type is an integer converted by
 * `ConvertToBinaryData` (i.e., integers up to 64 bits except for `bool`).
 * @retval false otherwise.
 */
template <class T>
constexpr auto
IsConvertibleInteger() noexcept  //
    -> bool
{
  return std::is_integral_v<T> && !std::is_same_v<T, bool> && sizeof(T) <= sizeof(uint64_t);
}

/**
 * @brief Convert into binary data (i.e., comparable using `std::memcmp`).
 *
 * @tparam T A target type.
 * @tparam Binary A destination binary type.
 * @param src A source instance.
 * @return The address of a converted data.
 * @note This function converts integers (up to 64 bits) and floating point
 * numbers into big-endian representations whose byte order follows the order
 * of source values. Every NaN is converted into the minimum value, and -0.0 is
 * converted into the same value as +0.0.
 * @note This function returns the address of a given instance for pointers and
 * other types including arrays, so the converted data's consistency depends on
 * the source instance. Note that such data are compared as raw bytes, so the
 * order of arrays with multi-byte elements does not follow their values.
 * @note This function stores converted data in a thread-local variable, so you
 * must copy the converted data before calling this again.
 */
template <class T, class Binary = uint8_t>
auto
ConvertToBinaryData(        //
    const T& src) noexcept  //
    -> const Binary*
{
  // NOLINTNEXTLINE(misc-const-correctness): written in integer/floating-point branches
  thread_local uint64_t buf{};  // zero filled for sources less than 64 bits

  if constexpr (IsConvertibleInteger<T>()) {
    /*------------------------*
     * Integers
     *------------------------*/
    using UInt = std::make_unsigned_t<T>;
    auto v = std::bit_cast<UInt>(src);
    if constexpr (std::is_signed_v<T>) {
      v ^= kSignBit<UInt>;  // keep the order of negative and positive values
    }
    const auto swapped = ByteSwap(v);
    std::memcpy(&buf, &swapped, sizeof(T));
    return reinterpret_cast<const Binary*>(&buf);
  } else if constexpr (std::is_same_v<T, float> || std::is_same_v<T, double>) {
    /*------------------------*
     * Floating point numbers
     *------------------------*/
    using UInt = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
    UInt v{};
    if (!std::isnan(src)) {                    // NaN is converted into zero
      const auto val = src == 0 ? T{0} : src;  // treat -0.0 as +0.0
      v = std::bit_cast<UInt>(val);
      v = std::signbit(val) ? static_cast<UInt>(~v) : static_cast<UInt>(v ^ kSignBit<UInt>);
    }
    const auto swapped = ByteSwap(v);
    std::memcpy(&buf, &swapped, sizeof(T));
    return reinterpret_cast<const Binary*>(&buf);
  } else if constexpr (std::is_pointer_v<T>) {
    /*------------------------*
     * Pointers
     *------------------------*/
    return reinterpret_cast<const Binary*>(src);
  } else {
    /*------------------------*
     * Others (including arrays)
     *------------------------*/
    return reinterpret_cast<const Binary*>(&src);
  }
}

/**
 * @brief Convert a given binary data into a destination type.
 *
 * @tparam T A destination type.
 * @tparam Binary A source binary type.
 * @param src A source binary data.
 * @return A converted data.
 * @note This function returns the address of a given binary data for pointers,
 * so the converted data's consistency depends on the source instance.
 */
template <class T, class Binary = uint8_t>
auto
ConvertFromBinaryData(                 //
    const Binary* const src) noexcept  //
    -> T
{
  if constexpr (IsConvertibleInteger<T>()) {
    /*------------------------*
     * Integers
     *------------------------*/
    using UInt = std::make_unsigned_t<T>;
    UInt v{};
    std::memcpy(&v, src, sizeof(T));
    v = ByteSwap(v);
    if constexpr (std::is_signed_v<T>) {
      v ^= kSignBit<UInt>;
    }
    return std::bit_cast<T>(v);
  } else if constexpr (std::is_same_v<T, float> || std::is_same_v<T, double>) {
    /*------------------------*
     * Floating point numbers
     *------------------------*/
    using UInt = std::conditional_t<std::is_same_v<T, float>, uint32_t, uint64_t>;
    UInt v{};
    std::memcpy(&v, src, sizeof(T));
    v = ByteSwap(v);
    if (v == 0) return std::numeric_limits<T>::quiet_NaN();
    if (v & kSignBit<UInt>) return std::bit_cast<T>(static_cast<UInt>(v ^ kSignBit<UInt>));
    return std::bit_cast<T>(static_cast<UInt>(~v));
  } else if constexpr (std::is_pointer_v<T>) {
    /*------------------------*
     * Pointers
     *------------------------*/
    return std::bit_cast<T>(src);
  } else {
    /*------------------------*
     * Others
     *------------------------*/
    std::array<std::byte, sizeof(T)> bytes{};
    std::memcpy(bytes.data(), src, sizeof(T));
    return std::bit_cast<T>(bytes);
  }
}

/*############################################################################*
 * Global types for the standard index APIs
 *############################################################################*/

/// @brief A data class without a pointer for variable-length data.
template <class T>
using WOPtr = std::conditional_t<IsVarLenData<T>(), std::remove_pointer_t<T>, T>;

/// @brief A data class for reading data (a pointer to read-only data for
/// variable-length data).
template <class T>
using ReadOnly = std::conditional_t<IsVarLenData<T>(), const WOPtr<T>*, T>;

/**
 * @brief A key for range scans: a key, its length, and a flag for indicating
 * that the key is included in a range (i.e., `kClosed`), or `std::nullopt`
 * for an unbounded range.
 *
 * @tparam Key A key class.
 */
template <class Key>
using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;

/**
 * @brief A function for merging a payload with a given payload or delta.
 *
 * The arguments are the current payload and its length, a given payload or
 * delta and its length, and a destination buffer that has the same capacity as
 * `PayloadBuf`. The return value is the length of a merged payload. The current
 * payload and the destination buffer are aligned for the payload class. Since
 * this function may be called multiple times due to retries, it must not have
 * side effects.
 *
 * @tparam Payload A payload class.
 * @tparam T A class of given payloads or deltas.
 */
template <class Payload, class T>
using Merger = size_t (*)(const WOPtr<Payload>* old_pay,
                          size_t old_len,
                          const WOPtr<T>* delta,
                          size_t delta_len,
                          WOPtr<Payload>* out_pay);

/**
 * @brief A function for checking whether a payload satisfies a condition.
 *
 * The arguments are a payload and its length. The payload is aligned for the
 * payload class. Since this function may be called multiple times due to
 * retries, it must not have side effects.
 *
 * @tparam Payload A payload class.
 */
template <class Payload>
using Predicate = bool (*)(const WOPtr<Payload>* pay, size_t pay_len);

/**
 * @brief A buffer for receiving payloads from indexes.
 *
 * @tparam Payload A payload class.
 * @tparam kMaxVarSize The maximum size of variable-length payloads.
 * @note `data` is not initialized by default to avoid unnecessary zeroing.
 */
template <class Payload, size_t kMaxVarSize>
struct PayloadBuf {  // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @return A stored payload.
   * @note For variable-length payloads, this function returns the read-only
   * pointer to this buffer.
   */
  [[nodiscard]]
  auto
  Get() const noexcept  //
      -> ReadOnly<Payload>
  {
    if constexpr (IsVarLenData<Payload>()) {
      return reinterpret_cast<ReadOnly<Payload>>(&data[0]);
    } else {
      return *reinterpret_cast<const Payload*>(&data[0]);
    }
  }

  /*##########################################################################*
   * Public member variables
   *##########################################################################*/

  /// @brief A region for storing a payload.
  /// @note This region is not initialized to avoid unnecessary zeroing.
  alignas(alignof(
      WOPtr<Payload>)) std::byte data[IsVarLenData<Payload>() ? kMaxVarSize : sizeof(Payload)];

  /// @brief The length of a stored payload.
  uint32_t len{};
};

/*############################################################################*
 * Global utilities for verifying arguments
 *############################################################################*/

/**
 * @brief Throw `std::invalid_argument` with a given message.
 *
 * @param msg An error message.
 * @throws std::invalid_argument Always.
 * @note This function is not inlined so that callers keep only comparisons
 * and branches in their hot paths, which promotes inlining verifiers.
 */
[[noreturn]] [[gnu::cold]] [[gnu::noinline]] inline void
ThrowInvalidArgument(  //
    const char* msg)
{
  throw std::invalid_argument{msg};
}

/**
 * @tparam T A class of keys or payloads.
 * @tparam kMaxVarSize The maximum length of variable-length data.
 * @return The maximum length of the data: `kMaxVarSize` for variable-length
 * data and `sizeof(T)` otherwise.
 */
template <class T, size_t kMaxVarSize>
constexpr auto
MaxSize() noexcept  //
    -> size_t
{
  return IsVarLenData<T>() ? kMaxVarSize : sizeof(T);
}

/**
 * @brief Check whether a given key length is valid.
 *
 * Variable-length keys must have from one to `kMaxVarKeySize` bytes, and
 * fixed-length keys must have just `sizeof(Key)` bytes.
 *
 * @tparam Key A key class.
 * @tparam kMaxVarKeySize The maximum length of variable-length keys.
 * @param key_len The length of a target key.
 * @throws std::invalid_argument if the key length is invalid.
 */
template <class Key, size_t kMaxVarKeySize>
constexpr void
VerifyKeyLength(  //
    const size_t key_len)
{
  if constexpr (IsVarLenData<Key>()) {
    if (key_len == 0 || key_len > kMaxVarKeySize) [[unlikely]] {
      ThrowInvalidArgument("The key length must be in [1, kMaxVarKeySize].");
    }
  } else {
    if (key_len != sizeof(Key)) [[unlikely]] {
      ThrowInvalidArgument("The key length must be equal to sizeof(Key).");
    }
  }
}

/**
 * @brief Check whether a given payload length is valid.
 *
 * Variable-length payloads must have at most `kMaxVarPaySize` bytes, and
 * fixed-length payloads must have just `sizeof(Payload)` bytes.
 *
 * @tparam Payload A payload class.
 * @tparam kMaxVarPaySize The maximum length of variable-length payloads.
 * @param pay_len The length of a target payload.
 * @throws std::invalid_argument if the payload length is invalid.
 */
template <class Payload, size_t kMaxVarPaySize>
constexpr void
VerifyPayloadLength(  //
    const size_t pay_len)
{
  if constexpr (IsVarLenData<Payload>()) {
    if (pay_len > kMaxVarPaySize) [[unlikely]] {
      ThrowInvalidArgument("The payload length must be in [0, kMaxVarPaySize].");
    }
  } else {
    if (pay_len != sizeof(Payload)) [[unlikely]] {
      ThrowInvalidArgument("The payload length must be equal to sizeof(Payload).");
    }
  }
}

/**
 * @brief Check whether given scan keys have valid lengths.
 *
 * @tparam Key A key class.
 * @tparam kMaxVarKeySize The maximum length of variable-length keys.
 * @param begin_key A begin key of a range scan (if it exists).
 * @param end_key An end key of a range scan (if it exists).
 * @throws std::invalid_argument if the length of a given key is invalid.
 */
template <class Key, size_t kMaxVarKeySize>
constexpr void
VerifyScanKeys(  //
    const ScanKey<Key>& begin_key,
    const ScanKey<Key>& end_key)
{
  if (begin_key) {
    VerifyKeyLength<Key, kMaxVarKeySize>(std::get<1>(*begin_key));
  }
  if (end_key) {
    VerifyKeyLength<Key, kMaxVarKeySize>(std::get<1>(*end_key));
  }
}

/**
 * @brief Verify a garbage collector shared with other indexes.
 *
 * @tparam GC A class of garbage collectors.
 * @param gc A garbage collector shared with other indexes.
 * @return The verified garbage collector.
 * @throws std::invalid_argument if the garbage collector is `nullptr`.
 * @note Indexes can call this function in their member initializer lists to
 * verify a garbage collector before using it.
 */
template <class GC>
[[nodiscard]]
auto
VerifyGC(                    //
    std::shared_ptr<GC> gc)  //
    -> std::shared_ptr<GC>
{
  if (!gc) [[unlikely]] {
    ThrowInvalidArgument("The garbage collector must not be nullptr.");
  }
  return gc;
}

}  // namespace dbgroup::index

#endif  // CPP_UTILITY_DBGROUP_INDEX_UTILITY_HPP_
