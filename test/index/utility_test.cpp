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

// the corresponding header
#include "dbgroup/index/utility.hpp"

// C++ standard libraries
#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// local sources
#include "common.hpp"
#include "dbgroup/lock/optimistic_lock.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Global constants
 *############################################################################*/

constexpr size_t kSize = 1E5;

/// @brief The length of keys in bulkload entries (different from their sizes).
constexpr size_t kEntryKeyLen = 5;

/// @brief The length of payloads in bulkload entries (different from their sizes).
constexpr size_t kEntryPayLen = 13;

/// @brief The maximum length of variable-length keys and payloads.
constexpr size_t kMaxVarSize = 32;

/*############################################################################*
 * Bulkload entries
 *############################################################################*/

/// @brief A large payload to be parsed without copying.
struct LargePayload {
  std::byte data[4096];
};

using Pair = std::pair<uint64_t, LargePayload>;
using Triple = std::tuple<uint64_t, LargePayload, uint32_t>;
using Quad = std::tuple<uint64_t, LargePayload, uint32_t, size_t>;
using VarPair = std::pair<const char*, uint64_t>;

template <class Entry>
concept CanParseEntry = requires { ParseEntry(std::declval<Entry>()); };

template <class Entry>
concept CanParseKey = requires { ParseKey(std::declval<Entry>()); };

template <class Entry>
concept CanParsePayload = requires { ParsePayload(std::declval<Entry>()); };

// parsers return references to keys and payloads in entries
static_assert(std::is_same_v<decltype(ParseEntry(std::declval<const Pair&>())),
                             std::tuple<const uint64_t&, const LargePayload&, size_t, size_t>>);
static_assert(std::is_same_v<decltype(ParseKey(std::declval<const Pair&>())),
                             std::pair<const uint64_t&, size_t>>);
static_assert(std::is_same_v<decltype(ParsePayload(std::declval<const Pair&>())),
                             std::pair<const LargePayload&, size_t>>);

// parsers accept lvalue entries
static_assert(CanParseEntry<Pair&> && CanParseEntry<const Pair&>);
static_assert(CanParseKey<Pair&> && CanParseKey<const Pair&>);
static_assert(CanParsePayload<Pair&> && CanParsePayload<const Pair&>);

// parsers reject temporary entries to avoid dangling references
static_assert(!CanParseEntry<Pair> && !CanParseEntry<const Pair>);
static_assert(!CanParseKey<Pair> && !CanParseKey<const Pair>);
static_assert(!CanParsePayload<Pair> && !CanParsePayload<const Pair>);

/*############################################################################*
 * Fixture definitions
 *############################################################################*/

template <class T>
class BinaryConverterFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    std::mt19937_64 rand_engine{kRandomSeed};  // NOLINT
    values_.reserve(kSize + 5);
    if constexpr (std::is_integral_v<T>) {
      // use boundary values and random bits to cover the whole range of types
      values_.emplace_back(std::numeric_limits<T>::lowest());
      values_.emplace_back(std::numeric_limits<T>::max());
      values_.emplace_back(T{0});
      values_.emplace_back(T{1});
      if constexpr (std::is_signed_v<T>) {
        values_.emplace_back(T{-1});
      }
      for (size_t i = 0; i < kSize; ++i) {
        const auto bits = rand_engine();
        T v{};
        std::memcpy(&v, &bits, sizeof(T));
        values_.emplace_back(v);
      }
    } else {
      constexpr T kRange = 1E8;
      std::uniform_real_distribution<T> dist{-kRange / 2, kRange / 2};
      for (size_t i = 0; i < kSize; ++i) {
        values_.emplace_back(dist(rand_engine));
      }
    }
    std::sort(values_.begin(), values_.end());
    values_.erase(std::unique(values_.begin(), values_.end()), values_.end());
  }

  void
  TearDown() override
  {
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  void
  VerifyMemCmp()
  {
    constexpr size_t kLen = sizeof(T);
    uint8_t lhs[kLen];
    uint8_t rhs[kLen];

    const auto size = values_.size() - 1;
    for (size_t i = 0; i < size; ++i) {
      std::memcpy(&lhs, ConvertToBinaryData(values_[i]), kLen);
      std::memcpy(&rhs, ConvertToBinaryData(values_[i + 1]), kLen);
      ASSERT_LT(std::memcmp(&lhs[0], &rhs[0], kLen), 0);
    }
  }

  void
  VerifyCmpAsUInt64()
  {
    const auto size = values_.size() - 1;
    for (size_t i = 0; i < size; ++i) {
      const auto lhs = ByteSwap(*ConvertToBinaryData<T, uint64_t>(values_[i]));
      const auto rhs = ByteSwap(*ConvertToBinaryData<T, uint64_t>(values_[i + 1]));
      ASSERT_LT(lhs, rhs);
    }
  }

  void
  VerifyRestore()
  {
    for (const auto v : values_) {
      const auto* const bin_data = ConvertToBinaryData(v);
      const auto restored = ConvertFromBinaryData<T>(bin_data);
      ASSERT_EQ(v, restored);
    }
  }

  void
  VerifyRestoreFromUnalignedData()
  {
    alignas(sizeof(T)) uint8_t page[sizeof(T) * 2]{};
    for (size_t offset = 1; offset < sizeof(T); ++offset) {
      for (const auto v : values_) {
        std::memcpy(&page[offset], ConvertToBinaryData(v), sizeof(T));
        const auto restored = ConvertFromBinaryData<T>(&page[offset]);
        ASSERT_EQ(v, restored);
      }
    }
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::vector<T> values_{};
};

/*############################################################################*
 * Preparation for typed testing
 *############################################################################*/

using Targets = ::testing::Types<uint64_t,
                                 uint32_t,
                                 uint16_t,
                                 uint8_t,
                                 int64_t,
                                 int32_t,
                                 int16_t,
                                 int8_t,
                                 unsigned long long,  // NOLINT
                                 long long,           // NOLINT
                                 char,
                                 char16_t,
                                 char32_t,
                                 wchar_t,
                                 float,
                                 double>;
TYPED_TEST_SUITE(BinaryConverterFixture, Targets);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TYPED_TEST(  //
    BinaryConverterFixture,
    ConvertedDataAreComparableUsingMemCmp)
{
  TestFixture::VerifyMemCmp();
}

TYPED_TEST(  //
    BinaryConverterFixture,
    ConvertedDataAreComparableAsUInt64)
{
  TestFixture::VerifyCmpAsUInt64();
}

TYPED_TEST(  //
    BinaryConverterFixture,
    RestoredValuesAreEquivalentWithSrcValues)
{
  TestFixture::VerifyRestore();
}

TYPED_TEST(  //
    BinaryConverterFixture,
    UnalignedDataAreRestoredCorrectly)
{
  TestFixture::VerifyRestoreFromUnalignedData();
}

/*----------------------------------------------------------------------------*
 * Special values of floating point numbers
 *----------------------------------------------------------------------------*/

template <class T>
class FloatingPointConverterFixture : public ::testing::Test
{
 protected:
  using Limits = std::numeric_limits<T>;

  /**
   * @param v A target value.
   * @return Converted binary data of a given value.
   */
  static auto
  ToBytes(        //
      const T v)  //
      -> std::vector<uint8_t>
  {
    std::vector<uint8_t> bytes(sizeof(T));
    std::memcpy(bytes.data(), ConvertToBinaryData(v), sizeof(T));
    return bytes;
  }

  void
  VerifySpecialValuesOrder()
  {
    // special values in ascending order
    const std::vector<T> values{
        -Limits::infinity(),  Limits::lowest(), T{-1}, -Limits::min(), -Limits::denorm_min(), T{0},
        Limits::denorm_min(), Limits::min(),    T{1},  Limits::max(),  Limits::infinity(),
    };
    for (size_t i = 0; i + 1 < values.size(); ++i) {
      EXPECT_LT(ToBytes(values[i]), ToBytes(values[i + 1])) << values[i] << " < " << values[i + 1];
    }
    for (const auto v : values) {
      const auto bytes = ToBytes(v);
      EXPECT_EQ(ConvertFromBinaryData<T>(bytes.data()), v);
    }
  }

  void
  VerifyZeros()
  {
    EXPECT_EQ(ToBytes(T{-0.0}), ToBytes(T{0.0}));
    const auto bytes = ToBytes(T{-0.0});
    const auto restored = ConvertFromBinaryData<T>(bytes.data());
    EXPECT_EQ(restored, T{0});
    EXPECT_FALSE(std::signbit(restored));
  }

  void
  VerifyNaN()
  {
    for (const auto nan : {Limits::quiet_NaN(), -Limits::quiet_NaN(), Limits::signaling_NaN()}) {
      const auto bytes = ToBytes(nan);
      EXPECT_EQ(bytes, std::vector<uint8_t>(sizeof(T), 0));  // the minimum value
      EXPECT_LT(bytes, ToBytes(-Limits::infinity()));
      EXPECT_TRUE(std::isnan(ConvertFromBinaryData<T>(bytes.data())));
    }
  }
};

using FloatingPointTargets = ::testing::Types<float, double>;
TYPED_TEST_SUITE(FloatingPointConverterFixture, FloatingPointTargets);

TYPED_TEST(  //
    FloatingPointConverterFixture,
    SpecialValuesKeepTheirOrder)
{
  TestFixture::VerifySpecialValuesOrder();
}

TYPED_TEST(  //
    FloatingPointConverterFixture,
    NegativeZeroIsConvertedIntoPositiveZero)
{
  TestFixture::VerifyZeros();
}

TYPED_TEST(  //
    FloatingPointConverterFixture,
    NaNIsConvertedIntoTheMinimumValue)
{
  TestFixture::VerifyNaN();
}

/*----------------------------------------------------------------------------*
 * C-string comparators
 *----------------------------------------------------------------------------*/

TEST(  //
    CompareAsCStringTest,
    StringsAreComparedInLexicographicalOrder)
{
  constexpr CompareAsCString kComp{};
  EXPECT_TRUE(kComp("abc", "abd"));
  EXPECT_FALSE(kComp("abd", "abc"));
  EXPECT_FALSE(kComp("abc", "abc"));
  EXPECT_TRUE(kComp("ab", "abc"));  // prefixes precede longer strings
  EXPECT_TRUE(kComp("", "a"));
  EXPECT_FALSE(kComp("", ""));
}

TEST(  //
    CompareAsCStringTest,
    NullIsLessThanAnyStrings)
{
  constexpr CompareAsCString kComp{};
  EXPECT_TRUE(kComp(nullptr, "abc"));
  EXPECT_TRUE(kComp(nullptr, ""));
  EXPECT_FALSE(kComp("abc", nullptr));
  EXPECT_FALSE(kComp("", nullptr));
  EXPECT_FALSE(kComp(nullptr, nullptr));
}

TEST(  //
    CompareAsCStringTest,
    InPlaceComparisonHasTheSameOrderAsOperator)
{
  constexpr CompareAsCString kComp{};
  const std::vector<std::string> keys{"", "a", "ab", "abc", "abd", "b", "\x7f", "\x80", "\xff"};
  for (const auto& lhs : keys) {
    for (const auto& rhs : keys) {
      const auto cmp = CompareAsCString::CompareInPlace(lhs.c_str(), lhs.size() + 1, rhs.c_str(),
                                                        rhs.size() + 1);
      EXPECT_EQ(cmp < 0, kComp(lhs.c_str(), rhs.c_str()));
      EXPECT_EQ(cmp > 0, kComp(rhs.c_str(), lhs.c_str()));
    }
  }
  EXPECT_LT(CompareAsCString::CompareInPlace(nullptr, 0, "", 1), 0);
}

TEST(  //
    CompareAsCStringTest,
    InPlaceComparisonReadsOnlyGivenRanges)
{
  // sanitizers detect reads of the outside of the region without '\0'
  constexpr size_t kLen = 4;
  const std::vector<char> corrupted(kLen, 'a');
  EXPECT_EQ(CompareAsCString::CompareInPlace("aaaaaaaa", 9, corrupted.data(), kLen), 0);
  EXPECT_LT(CompareAsCString::CompareInPlace("aa", 3, corrupted.data(), kLen), 0);
  EXPECT_GT(CompareAsCString::CompareInPlace("ab", 3, corrupted.data(), kLen), 0);
}

/*----------------------------------------------------------------------------*
 * Concepts for comparators
 *----------------------------------------------------------------------------*/

TEST(  //
    InPlaceComparableTest,
    OnlyComparatorsWithInPlaceComparisonSatisfyConcept)
{
  struct Throwable {
    auto CompareInPlace(const void*, size_t, const void*, size_t) const -> int;
  };
  struct FixedKey {
    std::array<std::byte, 64> data;
  };
  struct FixedComp {
    auto CompareInPlace(const FixedKey&, size_t, const void*, size_t) const noexcept -> int;
  };

  EXPECT_TRUE((InPlaceComparable<CompareAsCString, std::byte*>));
  EXPECT_TRUE((InPlaceComparable<FixedComp, FixedKey>));
  EXPECT_FALSE((InPlaceComparable<CompareAsCString, FixedKey>));
  EXPECT_FALSE((InPlaceComparable<CompareAsCString, char*>));  // stored as pointers by default
  EXPECT_FALSE((InPlaceComparable<CompareAsCString, uint64_t>));
  EXPECT_FALSE((InPlaceComparable<std::less<>, uint64_t>));
  EXPECT_FALSE((InPlaceComparable<Throwable, std::byte*>));  // must be noexcept
}

/*----------------------------------------------------------------------------*
 * Arrays
 *----------------------------------------------------------------------------*/

TEST(  //
    BinaryConverterTest,
    ArraysAreTreatedAsRawBytes)
{
  const char key16[16] = "abc";
  const char key8[8] = "abcdefg";
  const uint8_t key3[3] = {1, 2, 3};

  // converted data refer to the given arrays
  EXPECT_EQ(ConvertToBinaryData(key16), reinterpret_cast<const uint8_t*>(key16));
  EXPECT_EQ(ConvertToBinaryData(key8), reinterpret_cast<const uint8_t*>(key8));
  EXPECT_EQ(ConvertToBinaryData(key3), key3);

  // char arrays are compared in the lexicographical order
  const char lhs[8] = "abc";
  const char rhs[8] = "abd";
  uint8_t lhs_bin[8];
  std::memcpy(lhs_bin, ConvertToBinaryData(lhs), sizeof(lhs));
  EXPECT_LT(std::memcmp(lhs_bin, ConvertToBinaryData(rhs), sizeof(rhs)), 0);
}

/*----------------------------------------------------------------------------*
 * Bulkload entries
 *----------------------------------------------------------------------------*/

TEST(  //
    ParseEntryTest,
    PairsAreParsedWithTypeSizes)
{
  const Pair entry{1, {}};

  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  EXPECT_EQ(&key, &entry.first);
  EXPECT_EQ(&payload, &entry.second);
  EXPECT_EQ(key_len, sizeof(uint64_t));
  EXPECT_EQ(pay_len, sizeof(LargePayload));

  const auto [k_key, k_len] = ParseKey(entry);
  EXPECT_EQ(&k_key, &entry.first);
  EXPECT_EQ(k_len, sizeof(uint64_t));

  const auto [p_payload, p_len] = ParsePayload(entry);
  EXPECT_EQ(&p_payload, &entry.second);
  EXPECT_EQ(p_len, sizeof(LargePayload));
}

TEST(  //
    ParseEntryTest,
    TriplesAreParsedWithGivenKeyLengths)
{
  const Triple entry{1, {}, kEntryKeyLen};

  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  EXPECT_EQ(&key, &std::get<0>(entry));
  EXPECT_EQ(&payload, &std::get<1>(entry));
  EXPECT_EQ(key_len, kEntryKeyLen);
  EXPECT_EQ(pay_len, sizeof(LargePayload));

  const auto [k_key, k_len] = ParseKey(entry);
  EXPECT_EQ(&k_key, &std::get<0>(entry));
  EXPECT_EQ(k_len, kEntryKeyLen);

  const auto [p_payload, p_len] = ParsePayload(entry);
  EXPECT_EQ(&p_payload, &std::get<1>(entry));
  EXPECT_EQ(p_len, sizeof(LargePayload));
}

TEST(  //
    ParseEntryTest,
    QuadruplesAreParsedWithGivenLengths)
{
  const Quad entry{1, {}, kEntryKeyLen, kEntryPayLen};

  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  EXPECT_EQ(&key, &std::get<0>(entry));
  EXPECT_EQ(&payload, &std::get<1>(entry));
  EXPECT_EQ(key_len, kEntryKeyLen);
  EXPECT_EQ(pay_len, kEntryPayLen);

  const auto [k_key, k_len] = ParseKey(entry);
  EXPECT_EQ(&k_key, &std::get<0>(entry));
  EXPECT_EQ(k_len, kEntryKeyLen);

  const auto [p_payload, p_len] = ParsePayload(entry);
  EXPECT_EQ(&p_payload, &std::get<1>(entry));
  EXPECT_EQ(p_len, kEntryPayLen);
}

TEST(  //
    ParseEntryTest,
    PointerKeysAreReferredWithoutDereferencing)
{
  const char str[] = "abc";
  const VarPair entry{str, 1};

  // the returned key refers to the pointer in the entry, not the string
  const auto [key, payload, key_len, pay_len] = ParseEntry(entry);
  EXPECT_EQ(&key, &entry.first);
  EXPECT_EQ(key, str);
  EXPECT_EQ(&ParseKey(entry).first, &entry.first);
}

/*----------------------------------------------------------------------------*
 * Byte swapping
 *----------------------------------------------------------------------------*/

TEST(  //
    ByteSwapTest,
    SwapBytesBasedOnTypeSizes)
{
  EXPECT_EQ(ByteSwap(uint8_t{0x12}), uint8_t{0x12});
  EXPECT_EQ(ByteSwap(uint16_t{0x1234}), uint16_t{0x3412});
  EXPECT_EQ(ByteSwap(uint32_t{0x12345678U}), uint32_t{0x78563412U});
  EXPECT_EQ(ByteSwap(uint64_t{0x0123456789ABCDEFUL}), uint64_t{0xEFCDAB8967452301UL});

  // the same size as `uint64_t` but a different type
  EXPECT_EQ(ByteSwap(0x0123456789ABCDEFULL), 0xEFCDAB8967452301ULL);
}

TEST(  //
    VerIncrementTest,
    IncrementVersionBasedOnGivenMask)
{
  lock::OptimisticLock lock{};
  {
    auto grd = lock.LockX();
    VerIncrement<kInsDelMask>(grd);
  }
  const auto grd = lock.GetVersion();
  EXPECT_EQ(grd.GetVersion() + kInsDelMask, 0);
}

TEST(  //
    VerNETest,
    CompareVersionsOfGuardsAndValues)
{
  lock::OptimisticLock lock{};
  const auto old_grd = lock.GetVersion();
  const uint32_t old_ver = old_grd.GetVersion();
  {
    auto grd = lock.LockX();
    VerIncrement<kInsDelMask>(grd);
  }
  const auto new_grd = lock.GetVersion();
  const uint32_t new_ver = new_grd.GetVersion();

  // guards and version values can be mixed
  EXPECT_TRUE(VerNE<kInsDelMask>(old_grd, new_grd));
  EXPECT_TRUE(VerNE<kInsDelMask>(old_grd, new_ver));
  EXPECT_TRUE(VerNE<kInsDelMask>(old_ver, new_grd));
  EXPECT_TRUE(VerNE<kInsDelMask>(old_ver, new_ver));

  // only the bits in a mask are compared
  EXPECT_FALSE(VerNE<kSMOMask>(old_grd, new_ver));
  EXPECT_FALSE(VerNE<kSMOMask>(old_ver, new_ver));
}

TEST(  //
    VerEQTest,
    CompareVersionsOfGuardsAndValues)
{
  lock::OptimisticLock lock{};
  const auto old_grd = lock.GetVersion();
  const uint32_t old_ver = old_grd.GetVersion();
  {
    auto grd = lock.LockX();
    VerIncrement<kInsDelMask>(grd);
  }
  const auto new_grd = lock.GetVersion();
  const uint32_t new_ver = new_grd.GetVersion();

  // guards and version values can be mixed
  EXPECT_FALSE(VerEQ<kInsDelMask>(old_grd, new_grd));
  EXPECT_FALSE(VerEQ<kInsDelMask>(old_grd, new_ver));
  EXPECT_FALSE(VerEQ<kInsDelMask>(old_ver, new_grd));
  EXPECT_FALSE(VerEQ<kInsDelMask>(old_ver, new_ver));

  // only the bits in a mask are compared
  EXPECT_TRUE(VerEQ<kSMOMask>(old_grd, new_ver));
  EXPECT_TRUE(VerEQ<kSMOMask>(old_ver, new_ver));
}

/*----------------------------------------------------------------------------*
 * Argument verifiers
 *----------------------------------------------------------------------------*/

TEST(  //
    ThrowInvalidArgumentTest,
    ThrowInvalidArgumentWithGivenMessage)
{
  try {
    ThrowInvalidArgument("message");
    FAIL() << "ThrowInvalidArgument must throw an exception.";
  } catch (const std::invalid_argument& e) {
    EXPECT_EQ(std::string{e.what()}, "message");
  }
}

TEST(  //
    MaxSizeTest,
    MaxSizesAreTypeSizesOrGivenMaxSizes)
{
  static_assert(MaxSize<uint64_t, kMaxVarSize>() == sizeof(uint64_t));
  static_assert(MaxSize<uint32_t, kMaxVarSize>() == sizeof(uint32_t));
  static_assert(MaxSize<std::byte*, kMaxVarSize>() == kMaxVarSize);
}

TEST(  //
    VerifyKeyLengthTest,
    FixedLengthKeysMustHaveTypeSizes)
{
  EXPECT_NO_THROW((VerifyKeyLength<uint64_t, kMaxVarSize>(sizeof(uint64_t))));
  EXPECT_THROW((VerifyKeyLength<uint64_t, kMaxVarSize>(sizeof(uint64_t) - 1)),
               std::invalid_argument);
  EXPECT_THROW((VerifyKeyLength<uint64_t, kMaxVarSize>(sizeof(uint64_t) + 1)),
               std::invalid_argument);
}

TEST(  //
    VerifyKeyLengthTest,
    VariableLengthKeysMustBeNonEmptyAndNotExceedMaxSize)
{
  EXPECT_THROW((VerifyKeyLength<std::byte*, kMaxVarSize>(0)), std::invalid_argument);
  EXPECT_NO_THROW((VerifyKeyLength<std::byte*, kMaxVarSize>(1)));
  EXPECT_NO_THROW((VerifyKeyLength<std::byte*, kMaxVarSize>(kMaxVarSize)));
  EXPECT_THROW((VerifyKeyLength<std::byte*, kMaxVarSize>(kMaxVarSize + 1)), std::invalid_argument);
}

TEST(  //
    VerifyPayloadLengthTest,
    FixedLengthPayloadsMustHaveTypeSizes)
{
  EXPECT_NO_THROW((VerifyPayloadLength<uint32_t, kMaxVarSize>(sizeof(uint32_t))));
  EXPECT_THROW((VerifyPayloadLength<uint32_t, kMaxVarSize>(0)), std::invalid_argument);
  EXPECT_THROW((VerifyPayloadLength<uint32_t, kMaxVarSize>(sizeof(uint32_t) + 1)),
               std::invalid_argument);
}

TEST(  //
    VerifyPayloadLengthTest,
    VariableLengthPayloadsMustNotExceedMaxSize)
{
  EXPECT_NO_THROW((VerifyPayloadLength<std::byte*, kMaxVarSize>(0)));
  EXPECT_NO_THROW((VerifyPayloadLength<std::byte*, kMaxVarSize>(kMaxVarSize)));
  EXPECT_THROW((VerifyPayloadLength<std::byte*, kMaxVarSize>(kMaxVarSize + 1)),
               std::invalid_argument);
}

TEST(  //
    VerifyScanKeysTest,
    BothScanKeysAreVerifiedIfTheyExist)
{
  using Key = std::byte*;
  constexpr auto kVerify = VerifyScanKeys<Key, kMaxVarSize>;
  const ScanKey<Key> valid{std::tuple{nullptr, kMaxVarSize, kClosed}};
  const ScanKey<Key> invalid{std::tuple{nullptr, kMaxVarSize + 1, kClosed}};

  EXPECT_NO_THROW(kVerify(std::nullopt, std::nullopt));
  EXPECT_NO_THROW(kVerify(valid, std::nullopt));
  EXPECT_NO_THROW(kVerify(std::nullopt, valid));
  EXPECT_NO_THROW(kVerify(valid, valid));
  EXPECT_THROW(kVerify(invalid, std::nullopt), std::invalid_argument);
  EXPECT_THROW(kVerify(std::nullopt, invalid), std::invalid_argument);
  EXPECT_THROW(kVerify(valid, invalid), std::invalid_argument);
}

TEST(  //
    VerifyGCTest,
    OnlyNonNullGCsArePassedThrough)
{
  auto gc = std::make_shared<int>(0);
  EXPECT_EQ(VerifyGC(gc), gc);
  EXPECT_THROW(static_cast<void>(VerifyGC(std::shared_ptr<int>{})), std::invalid_argument);
}

}  // namespace dbgroup::index::test
