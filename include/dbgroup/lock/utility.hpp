/*
 * Copyright 2021 Database Group, Nagoya University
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

#ifndef CPP_UTILITY_DBGROUP_LOCK_UTILITY_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_UTILITY_HPP_

// C++ standard libraries
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <thread>

// define spinlock hints if exist
#ifdef CPP_UTILITY_HAS_SPINLOCK_HINT
#include <x86intrin.h>
#define CPP_UTILITY_SPINLOCK_HINT _mm_pause();
#else
#define CPP_UTILITY_SPINLOCK_HINT /* do nothing */
#endif

namespace dbgroup::lock
{
/*############################################################################*
 * Lock concepts
 *############################################################################*/

/**
 * @brief A concept for representing guard classes.
 *
 * @tparam T A target class.
 */
template <class T>
concept GuardClass = requires(T& x) {
  // public APIs
  { static_cast<bool>(x) } noexcept -> std::convertible_to<bool>;
};

/**
 * @brief A concept for representing guard classes with version values.
 *
 * @tparam T A target class.
 */
template <class T>
concept VersionedGuard = GuardClass<T> && requires(T& x) {
  // public APIs
  { x.GetVersion() } noexcept -> std::convertible_to<uint32_t>;
};

/**
 * @brief A concept for representing guard classes of shared-with-intent-exclusive
 * locks.
 *
 * @tparam T A target class.
 * @tparam SGuard A corresponding shared guard class.
 * @tparam XGuard A corresponding exclusive guard class.
 */
template <class T, class SGuard, class XGuard>
concept PessimisticSIXGuard = GuardClass<T> && requires(T& x) {
  // public APIs
  { x.UpgradeToX() } noexcept -> std::convertible_to<XGuard>;
  { x.DowngradeToS() } noexcept -> std::convertible_to<SGuard>;
};

/**
 * @brief A concept for representing guard classes of exclusive locks.
 *
 * @tparam T A target class.
 * @tparam SGuard A corresponding shared guard class.
 * @tparam SIXGuard A corresponding shared-with-intent-exclusive guard class.
 */
template <class T, class SGuard, class SIXGuard>
concept PessimisticXGuard = GuardClass<T> && requires(T& x) {
  // public APIs
  { x.DowngradeToSIX() } noexcept -> std::convertible_to<SIXGuard>;
  { x.DowngradeToS() } noexcept -> std::convertible_to<SGuard>;
};

/**
 * @brief A concept for representing guard classes of exclusive locks in OCC.
 *
 * @tparam T A target class.
 */
template <class T>
concept OptimisticXGuard = requires(T& x, uint32_t ver) {
  // public APIs
  { static_cast<bool>(x) } noexcept -> std::convertible_to<bool>;
  { x.GetVersion() } noexcept -> std::convertible_to<uint32_t>;
  x.SetVersion(ver);
  { x.ResetVersion() } noexcept;
};

/**
 * @brief A concept for representing guard classes of OCC-based read procedures.
 *
 * @tparam T A target class.
 * @tparam XGuard A corresponding exclusive guard class.
 * @note `ImmediateVerify` (verification without waiting for exclusive locks to
 * be released) is optional.
 */
template <class T, class XGuard>
concept OptimisticReadGuard = requires(T& x, uint32_t mask, size_t max_retry) {
  // public APIs
  { static_cast<bool>(x) } -> std::convertible_to<bool>;
  { x.GetVersion() } noexcept -> std::convertible_to<uint32_t>;
  requires requires {
    { x.VerifyVersion(mask) } noexcept -> std::convertible_to<bool>;
  } || requires {
    { x.VerifyVersion(mask, max_retry) } noexcept -> std::convertible_to<bool>;
  };
  { x.TryLockX(mask) } noexcept -> std::convertible_to<XGuard>;
};

/**
 * @brief A concept for representing guard classes of OCC-based read procedures
 * that can fall back to pessimistic locking.
 *
 * @tparam T A target class.
 * @tparam SGuard A corresponding shared guard class.
 * @tparam SIXGuard A corresponding shared-with-intent-exclusive guard class.
 * @tparam XGuard A corresponding exclusive guard class.
 */
template <class T, class SGuard, class SIXGuard, class XGuard>
concept HybridReadGuard = OptimisticReadGuard<T, XGuard> && requires(T& x, uint32_t mask) {
  // public APIs
  { x.TryLockS(mask) } noexcept -> std::convertible_to<SGuard>;
  { x.TryLockSIX(mask) } noexcept -> std::convertible_to<SIXGuard>;
};

/**
 * @brief A concept for representing pessimistic locks.
 *
 * @tparam T A target class.
 */
template <class T>
concept PessimisticallyLockable = requires(T& x) {
  // public types
  requires GuardClass<typename T::SGuard>;
  requires PessimisticSIXGuard<typename T::SIXGuard, typename T::SGuard, typename T::XGuard>;
  requires PessimisticXGuard<typename T::XGuard, typename T::SGuard, typename T::SIXGuard>;

  // public APIs
  { x.LockS() } -> std::convertible_to<typename T::SGuard>;
  { x.LockSIX() } -> std::convertible_to<typename T::SIXGuard>;
  { x.LockX() } -> std::convertible_to<typename T::XGuard>;
};

/**
 * @brief A concept for representing optimistic locks.
 *
 * @tparam T A target class.
 */
template <class T>
concept OptimisticallyLockable = requires(T& x) {
  // public types
  requires OptimisticXGuard<typename T::XGuard>;
  requires OptimisticReadGuard<typename T::OptGuard, typename T::XGuard>;

  // public APIs
  { x.LockX() } -> std::convertible_to<typename T::XGuard>;
  { x.GetVersion() } noexcept -> std::convertible_to<typename T::OptGuard>;
};

/**
 * @brief A concept for representing locks that support both pessimistic and
 * optimistic locking and can switch between them.
 *
 * @tparam T A target class.
 */
template <class T>
concept HybridLockable = PessimisticallyLockable<T> && OptimisticallyLockable<T> && requires {
  // public types
  requires VersionedGuard<typename T::SGuard>;
  requires VersionedGuard<typename T::SIXGuard>;
  requires HybridReadGuard<typename T::OptGuard, typename T::SGuard, typename T::SIXGuard,
                           typename T::XGuard>;
};

/**
 * @brief A concept for representing locks.
 *
 * @tparam T A target class.
 */
template <class T>
concept Lockable = PessimisticallyLockable<T> || OptimisticallyLockable<T>;

/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The maximum number of retries for preventing busy loops.
constexpr size_t kRetryNum{CPP_UTILITY_SPINLOCK_RETRY_NUM};

/// @brief A back-off time interval for preventing busy loops.
constexpr std::chrono::microseconds kBackOffTime{CPP_UTILITY_BACKOFF_TIME};

/// @brief A bitmask for extracting all 32 bits.
constexpr uint32_t kNoMask = ~0U;

/*############################################################################*
 * Internal utilities
 *############################################################################*/

/**
 * @brief Execute a given procedure until it succeeds.
 *
 * @tparam Func A class of callable objects (e.g., lambdas) that return bool.
 * @tparam Wait A class of callable objects for waiting.
 * @param proc A target procedure.
 * @param wait A procedure for waiting after retrying `kRetryNum` times.
 */
template <std::predicate Func, std::invocable Wait>
void
SpinUntil(  //
    Func proc,
    Wait wait) noexcept(noexcept(proc()))
{
  while (true) {
    for (size_t i = 0; true; ++i) {
      if (proc()) return;
      if (i >= kRetryNum) break;
      CPP_UTILITY_SPINLOCK_HINT
    }
    wait();
  }
}

/**
 * @brief Execute a given procedure with spinning and backoff.
 *
 * @tparam Func A class of callable objects (e.g., lambdas) that return bool.
 * @param proc A target procedure.
 * @note Capture local copies instead of member variables in `proc`; memory
 * fences and atomic operations may force reloading member variables.
 */
template <std::predicate Func>
void
SpinWithBackoff(  //
    Func proc) noexcept(noexcept(proc()))
{
  SpinUntil(proc, [] { std::this_thread::sleep_for(kBackOffTime); });
}

/**
 * @brief Execute a given procedure with spinning and yield.
 *
 * @tparam Func A class of callable objects (e.g., lambdas) that return bool.
 * @param proc A target procedure.
 * @note Capture local copies instead of member variables in `proc`; memory
 * fences and atomic operations may force reloading member variables.
 */
template <std::predicate Func>
void
SpinWithYield(  //
    Func proc) noexcept(noexcept(proc()))
{
  SpinUntil(proc, [] { std::this_thread::yield(); });
}

}  // namespace dbgroup::lock

#endif  // CPP_UTILITY_DBGROUP_LOCK_UTILITY_HPP_
