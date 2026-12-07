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

#ifndef CPP_UTILITY_DBGROUP_LOCK_PESSIMISTIC_LOCK_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_PESSIMISTIC_LOCK_HPP_

// C++ standard libraries
#include <atomic>
#include <cassert>
#include <cstdint>
#include <type_traits>
#include <utility>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/component/unique_guard.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock
{
/**
 * @brief A pessimistic backoff lock.
 *
 * The 64-bit lock word consists of the following fields:
 *
 * | Bits   | Field   | Description                                    |
 * |--------|---------|------------------------------------------------|
 * | 63     | X       | An exclusive lock flag.                        |
 * | 62     | SIX     | A shared-with-intent-exclusive lock flag.      |
 * | 61..0  | S       | The number of shared lock holders.             |
 */
class PessimisticLock
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using SMode = component::SMode;
  using SIXMode = component::SIXMode;
  using XMode = component::XMode;
  using SGuardBase = component::UniqueGuard<PessimisticLock, SMode>;
  using SIXGuardBase = component::UniqueGuard<PessimisticLock, SIXMode>;
  using XGuardBase = component::UniqueGuard<PessimisticLock, XMode>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /**
   * @brief A scoped guard for shared locks.
   *
   */
  class SGuard;

  /**
   * @brief A scoped guard for shared-with-intent-exclusive locks.
   *
   */
  class SIXGuard;

  /**
   * @brief A scoped guard for exclusive locks.
   *
   */
  class XGuard;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr PessimisticLock() noexcept = default;

  PessimisticLock(const PessimisticLock&) = delete;
  PessimisticLock(PessimisticLock&&) = delete;

  auto operator=(const PessimisticLock&) -> PessimisticLock& = delete;
  auto operator=(PessimisticLock&&) -> PessimisticLock& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~PessimisticLock() = default;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Get a shared lock.
   *
   * @return A guard instance for the acquired lock.
   * @note This function does not give up acquiring a lock and continues with
   * spinlock and back-off.
   */
  [[nodiscard]]
  auto LockS() noexcept  //
      -> SGuard;

  /**
   * @brief Get a shared-with-intent-exclusive lock.
   *
   * @return A guard instance for the acquired lock.
   * @note This function does not give up acquiring a lock and continues with
   * spinlock and back-off.
   */
  [[nodiscard]]
  auto LockSIX() noexcept  //
      -> SIXGuard;

  /**
   * @brief Get an exclusive lock.
   *
   * @return A guard instance for the acquired lock.
   * @note This function does not give up acquiring a lock and continues with
   * spinlock and back-off.
   */
  [[nodiscard]]
  auto LockX() noexcept  //
      -> XGuard;

  /*##########################################################################*
   * Public type definitions
   *##########################################################################*/

  class SGuard : public SGuardBase
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr SGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     */
    constexpr explicit SGuard(  //
        PessimisticLock* const dest) noexcept
        : SGuardBase{dest}
    {
    }
  };

  class SIXGuard : public SIXGuardBase
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr SIXGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     */
    constexpr explicit SIXGuard(  //
        PessimisticLock* const dest) noexcept
        : SIXGuardBase{dest}
    {
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @brief Upgrade this lock to an X lock.
     *
     * @return The lock guard for an X lock.
     * @note After calling the function, this lock guard abandons the lock's
     * ownership.
     */
    [[nodiscard]]
    auto
    UpgradeToX() noexcept  //
        -> XGuard
    {
      if (!dest_) [[unlikely]] {
        return XGuard{};
      }

      auto cur = dest_->LockWord().fetch_xor(kXMask, kRelaxed);
      assert((cur & kXMask) == kSIXLock);
      while (cur & kSMask) {
        CPP_UTILITY_SPINLOCK_HINT
        cur = dest_->LockWord().load(kAcquire);
      }
      return XGuard{std::exchange(dest_, nullptr)};
    }

    /**
     * @brief Downgrade this lock to an S lock.
     *
     * @return The lock guard for an S lock.
     * @note After calling the function, this lock guard abandons the lock's
     * ownership.
     */
    [[nodiscard]]
    auto
    DowngradeToS() noexcept  //
        -> SGuard
    {
      if (!dest_) [[unlikely]] {
        return SGuard{};
      }

      // SIX locks do not modify data, so this does not need to publish anything
      [[maybe_unused]] const auto ret = dest_->LockWord().fetch_sub(kSIXLock - kSLock, kRelaxed);
      assert((ret & kXMask) == kSIXLock);
      return SGuard{std::exchange(dest_, nullptr)};
    }
  };

  class XGuard : public XGuardBase
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr XGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     */
    constexpr explicit XGuard(  //
        PessimisticLock* const dest) noexcept
        : XGuardBase{dest}
    {
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @brief Downgrade this lock to an SIX lock.
     *
     * @return The lock guard for an SIX lock.
     * @note After calling the function, this lock guard abandons the lock's
     * ownership.
     */
    [[nodiscard]]
    auto
    DowngradeToSIX() noexcept  //
        -> SIXGuard
    {
      if (!dest_) [[unlikely]] {
        return SIXGuard{};
      }

      [[maybe_unused]] const auto ret = dest_->LockWord().fetch_xor(kXMask, kRelease);
      assert((ret & kXMask) == kXLock);
      return SIXGuard{std::exchange(dest_, nullptr)};
    }

    /**
     * @brief Downgrade this lock to an S lock.
     *
     * @return The lock guard for an S lock.
     * @note After calling the function, this lock guard abandons the lock's
     * ownership.
     */
    [[nodiscard]]
    auto
    DowngradeToS() noexcept  //
        -> SGuard
    {
      if (!dest_) [[unlikely]] {
        return SGuard{};
      }

      // X locks have waited for all the shared lock holders to release their locks
      [[maybe_unused]] const auto ret = dest_->LockWord().fetch_sub(kXLock - kSLock, kRelease);
      assert(ret == kXLock);
      return SGuard{std::exchange(dest_, nullptr)};
    }
  };

 private:
  /*##########################################################################*
   * Friend classes
   *##########################################################################*/

  template <class, class, class>
  friend class component::UniqueGuard;

  /*##########################################################################*
   * Internal APIs
   *##########################################################################*/

  /**
   * @return An atomic reference to the lock state.
   * @note All the accesses to the lock state must be done via this function.
   */
  [[nodiscard]]
  auto
  LockWord() const noexcept  //
      -> std::atomic_ref<uint64_t>
  {
    return std::atomic_ref{lock_};
  }

  /**
   * @brief Release a lock held by a guard.
   *
   * @tparam Mode A tag for representing the mode of a held lock.
   * @tparam Context A class of additional states for unlocking.
   * @param ctx Additional states held by the guard.
   */
  template <class Mode, class Context>
  void
  Unlock(  //
      [[maybe_unused]] const Context& ctx) noexcept
  {
    if constexpr (std::is_same_v<Mode, SMode>) {
      UnlockS();
    } else if constexpr (std::is_same_v<Mode, SIXMode>) {
      UnlockSIX();
    } else {
      static_assert(std::is_same_v<Mode, XMode>);
      UnlockX();
    }
  }

  /**
   * @brief Release a shared lock.
   *
   * @note If a thread calls this function without acquiring an S lock, it will
   * corrupt an internal lock state.
   */
  void
  UnlockS() noexcept
  {
    [[maybe_unused]] const auto ret = LockWord().fetch_sub(kSLock, kRelease);
    assert(ret & kSMask);
  }

  /**
   * @brief Release a shared-with-intent-exclusive lock.
   *
   * @note If a thread calls this function without acquiring an SIX lock, it
   * will corrupt an internal lock state.
   */
  void
  UnlockSIX() noexcept
  {
    [[maybe_unused]] const auto ret = LockWord().fetch_xor(kSIXLock, kRelease);
    assert((ret & kXMask) == kSIXLock);
  }

  /**
   * @brief Release an exclusive lock.
   *
   * @note If a thread calls this function without acquiring an X lock, it will
   * corrupt an internal lock state.
   */
  void
  UnlockX() noexcept
  {
    [[maybe_unused]] const auto ret = LockWord().fetch_xor(kXLock, kRelease);
    assert((ret & kXMask) == kXLock);
  }

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A lock state representing no locks.
  static constexpr uint64_t kNoLocks = 0UL;

  /// @brief A lock state representing a shared lock.
  static constexpr uint64_t kSLock = 1UL;

  /// @brief A lock state representing a shared-with-intent-exclusive lock.
  static constexpr uint64_t kSIXLock = 1UL << 62UL;

  /// @brief A lock state representing an exclusive lock.
  static constexpr uint64_t kXLock = 1UL << 63UL;

  /// @brief A bit mask for extracting an SIX/X-lock state.
  static constexpr uint64_t kXMask = kSIXLock | kXLock;

  /// @brief A bit mask for extracting an S-lock state.
  static constexpr uint64_t kSMask = ~kXMask;

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(std::atomic_ref<uint64_t>::is_always_lock_free);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The current lock state (accessed only via `LockWord`).
  alignas(std::atomic_ref<uint64_t>::required_alignment) mutable uint64_t lock_;
};

/*############################################################################*
 * Static assertions
 *############################################################################*/

static_assert(Lockable<PessimisticLock>);
static_assert(PessimisticallyLockable<PessimisticLock>);
static_assert(std::is_trivially_default_constructible_v<PessimisticLock>);
static_assert(std::is_trivially_destructible_v<PessimisticLock>);

}  // namespace dbgroup::lock

#endif  // CPP_UTILITY_DBGROUP_LOCK_PESSIMISTIC_LOCK_HPP_
