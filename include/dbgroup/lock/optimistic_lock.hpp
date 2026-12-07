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

#ifndef CPP_UTILITY_DBGROUP_LOCK_OPTIMISTIC_LOCK_HPP_
#define CPP_UTILITY_DBGROUP_LOCK_OPTIMISTIC_LOCK_HPP_

// C++ standard libraries
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <utility>

// local sources
#include "dbgroup/constants.hpp"
#include "dbgroup/lock/utility.hpp"

namespace dbgroup::lock
{
/**
 * @brief An optimistic backoff lock.
 *
 * The 64-bit lock word consists of the following fields:
 *
 * | Bits   | Field   | Description                                    |
 * |--------|---------|------------------------------------------------|
 * | 63     | X       | An exclusive lock flag.                        |
 * | 62     | SIX     | A shared-with-intent-exclusive lock flag.      |
 * | 61..32 | S       | The number of shared lock holders.             |
 * | 31..0  | Version | A version value for optimistic reads.          |
 */
class OptimisticLock
{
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

  /**
   * @brief A guard for optimistic reads with version-based verification.
   *
   */
  class OptGuard;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  constexpr OptimisticLock() noexcept = default;

  OptimisticLock(const OptimisticLock&) = delete;
  OptimisticLock(OptimisticLock&&) = delete;

  auto operator=(const OptimisticLock&) -> OptimisticLock& = delete;
  auto operator=(OptimisticLock&&) -> OptimisticLock& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~OptimisticLock() = default;

  /*##########################################################################*
   * Optimistic lock APIs
   *##########################################################################*/

  /**
   * @return An empty guard instance with the current version value.
   *
   * @note This function does not give up reading a version value and continues
   * with busy waiting.
   */
  [[nodiscard]]
  auto
  GetVersion() noexcept  //
      -> OptGuard
  {
    uint64_t cur{};
    while (true) {
      cur = LockWord().load(kAcquire);
      if ((cur & kXLock) == kNoLocks) [[likely]] {
        break;
      }
      CPP_UTILITY_SPINLOCK_HINT
    }
    return OptGuard{this, static_cast<uint32_t>(cur)};
  }

  /*##########################################################################*
   * Pessimistic lock APIs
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

  class SGuard
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr SGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param ver The current version.
     */
    constexpr explicit SGuard(  //
        OptimisticLock* const dest,
        const uint32_t ver) noexcept
        : dest_{dest}
        , ver_{ver}
    {
    }

    SGuard(const SGuard&) = delete;

    constexpr SGuard(  //
        SGuard&& obj) noexcept
        : dest_{std::exchange(obj.dest_, nullptr)}
        , ver_{obj.ver_}
    {
    }

    auto operator=(const SGuard&) -> SGuard& = delete;

    auto
    operator=(                  //
        SGuard&& rhs) noexcept  //
        -> SGuard&
    {
      if (dest_) {
        dest_->UnlockS();
      }
      dest_ = std::exchange(rhs.dest_, nullptr);
      ver_ = rhs.ver_;
      return *this;
    }

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy this instance and release a lock if holding.
     *
     */
    ~SGuard()
    {
      if (dest_) {
        dest_->UnlockS();
      }
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @retval true if this instance has the lock ownership.
     * @retval false otherwise.
     */
    constexpr explicit
    operator bool() const noexcept
    {
      return dest_;
    }

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return ver_;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The address of a target lock.
    OptimisticLock* dest_{};

    /// @brief A version when creating this guard.
    uint32_t ver_{};
  };

  class SIXGuard
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr SIXGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param ver The current version.
     */
    constexpr explicit SIXGuard(  //
        OptimisticLock* const dest,
        const uint32_t ver) noexcept
        : dest_{dest}
        , ver_{ver}
    {
    }

    SIXGuard(const SIXGuard&) = delete;

    constexpr SIXGuard(  //
        SIXGuard&& obj) noexcept
        : dest_{std::exchange(obj.dest_, nullptr)}
        , ver_{obj.ver_}
    {
    }

    auto operator=(const SIXGuard&) -> SIXGuard& = delete;

    auto
    operator=(                    //
        SIXGuard&& rhs) noexcept  //
        -> SIXGuard&
    {
      if (dest_) {
        dest_->UnlockSIX();
      }
      dest_ = std::exchange(rhs.dest_, nullptr);
      ver_ = rhs.ver_;
      return *this;
    }

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy this instance and release a lock if holding.
     *
     */
    ~SIXGuard()
    {
      if (dest_) {
        dest_->UnlockSIX();
      }
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @retval true if this instance has the lock ownership.
     * @retval false otherwise.
     */
    constexpr explicit
    operator bool() const noexcept
    {
      return dest_;
    }

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return ver_;
    }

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
      std::atomic_thread_fence(kRelease);  // make the X bit visible before writes
      assert(static_cast<uint32_t>(cur) == ver_);
      return XGuard{std::exchange(dest_, nullptr), ver_};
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
      return SGuard{std::exchange(dest_, nullptr), ver_};
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The address of a target lock.
    OptimisticLock* dest_{};

    /// @brief A version when creating this guard.
    uint32_t ver_{};
  };

  class XGuard
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr XGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param ver The current version.
     */
    constexpr XGuard(  //
        OptimisticLock* const dest,
        const uint32_t ver) noexcept
        : dest_{dest}
        , old_ver_{ver}
        , new_ver_{ver + 1U}
    {
    }

    XGuard(const XGuard&) = delete;

    constexpr XGuard(  //
        XGuard&& obj) noexcept
        : dest_{std::exchange(obj.dest_, nullptr)}
        , old_ver_{obj.old_ver_}
        , new_ver_{obj.new_ver_}
    {
    }

    auto operator=(const XGuard&) -> XGuard& = delete;

    auto
    operator=(                  //
        XGuard&& rhs) noexcept  //
        -> XGuard&
    {
      if (dest_) {
        dest_->UnlockX(new_ver_);
      }
      dest_ = std::exchange(rhs.dest_, nullptr);
      old_ver_ = rhs.old_ver_;
      new_ver_ = rhs.new_ver_;
      return *this;
    }

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy this instance and release a lock if holding.
     *
     */
    ~XGuard()
    {
      if (dest_) {
        dest_->UnlockX(new_ver_);
      }
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @retval true if this instance has the lock ownership.
     * @retval false otherwise.
     */
    constexpr explicit
    operator bool() const noexcept
    {
      return dest_;
    }

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return old_ver_;
    }

    /**
     * @brief Set a desired version after unlocking.
     *
     * @param ver A desired version after unlocking.
     * @note If `ver` is the same as the version when acquiring this lock (i.e.,
     * the result of `GetVersion()`), the caller must guarantee that no data
     * protected by this lock has been modified. Optimistic readers rely on this
     * guarantee to tolerate the ABA problem of lock words.
     */
    constexpr void
    SetVersion(  //
        const uint32_t ver) noexcept
    {
      new_ver_ = ver;
    }

    /**
     * @brief Reset the version after unlocking to the version when this lock
     * was acquired (i.e., the result of `GetVersion()`).
     *
     * Unlocking increments the version by default, so this function is useful
     * when a writer gives up modifying the protected data (e.g., if it fails
     * to acquire another lock), not to fail concurrent optimistic readers.
     *
     * @note The caller must guarantee that no data protected by this lock has
     * been modified.
     */
    constexpr void
    ResetVersion() noexcept
    {
      new_ver_ = old_ver_;
    }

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

      assert((dest_->LockWord().load(kRelaxed) & kAllLockMask) == kXLock);
      dest_->LockWord().store(kSIXLock | new_ver_, kRelease);
      return SIXGuard{std::exchange(dest_, nullptr), new_ver_};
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

      assert((dest_->LockWord().load(kRelaxed) & kAllLockMask) == kXLock);
      dest_->LockWord().store(kSLock | new_ver_, kRelease);
      return SGuard{std::exchange(dest_, nullptr), new_ver_};
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The address of a target lock.
    OptimisticLock* dest_{};

    /// @brief A version when creating this guard.
    uint32_t old_ver_{};

    /// @brief A version when failing verification.
    uint32_t new_ver_{};
  };

  class OptGuard
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    constexpr OptGuard() noexcept = default;

    /**
     * @param dest The address of a target lock.
     * @param ver The current version.
     */
    constexpr OptGuard(  //
        OptimisticLock* const dest,
        const uint32_t ver) noexcept
        : dest_{dest}
        , ver_{ver}
    {
    }

    OptGuard(const OptGuard&) = delete;

    constexpr OptGuard(  //
        OptGuard&& obj) noexcept
        : dest_{std::exchange(obj.dest_, nullptr)}
        , retry_num_{obj.retry_num_}
        , ver_{obj.ver_}
        , has_lock_{std::exchange(obj.has_lock_, false)}
    {
    }

    auto operator=(const OptGuard&) -> OptGuard& = delete;

    auto
    operator=(                    //
        OptGuard&& rhs) noexcept  //
        -> OptGuard&
    {
      if (dest_ && has_lock_) [[unlikely]] {
        dest_->UnlockS();
      }
      dest_ = std::exchange(rhs.dest_, nullptr);
      ver_ = rhs.ver_;
      retry_num_ = rhs.retry_num_;
      has_lock_ = std::exchange(rhs.has_lock_, false);
      return *this;
    }

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    /**
     * @brief Destroy this instance and release a lock if holding.
     *
     */
    ~OptGuard()
    {
      if (dest_ && has_lock_) [[unlikely]] {
        dest_->UnlockS();
      }
    }

    /*########################################################################*
     * Public getters
     *########################################################################*/

    /**
     * @retval true if this instance has a valid version.
     * @retval false otherwise.
     */
    constexpr explicit
    operator bool() const noexcept
    {
      return dest_;
    }

    /**
     * @return The version when this guard was created.
     */
    [[nodiscard]]
    constexpr auto
    GetVersion() const noexcept  //
        -> uint32_t
    {
      return ver_;
    }

    /*########################################################################*
     * Public APIs
     *########################################################################*/

    /**
     * @param mask A bitmask for representing bits to be verified.
     * @param max_retry Using a shared lock after retrying this number of times.
     * @retval true if a target version does not change from an expected one.
     * @retval false otherwise.
     * @note If the version verification failed, this function may wait to
     * update internal fields.
     */
    [[nodiscard]]
    auto
    VerifyVersion(  //
        const uint32_t mask = kNoMask,
        const size_t max_retry = std::numeric_limits<size_t>::max()) noexcept  //
        -> bool
    {
      if (has_lock_) [[unlikely]] {
        dest_->UnlockS();
        has_lock_ = false;
        return true;
      }

      // verify using the optimistic read procedure
      uint64_t cur;
      const auto expected = ver_;
      while (true) {
        std::atomic_thread_fence(kAcquire);
        cur = dest_->LockWord().load(kAcquire);
        if ((cur & kXLock) == kNoLocks) [[likely]] {
          break;
        }
        CPP_UTILITY_SPINLOCK_HINT
      }
      ver_ = static_cast<uint32_t>(cur);
      if (((ver_ ^ expected) & mask) == 0) [[likely]] {
        return true;
      }
      if (retry_num_++ < max_retry) return false;  // continue with OCC

      FallBackToSLock();
      return false;
    }

    /**
     * @param mask A bitmask for representing bits to be verified.
     * @retval true if a target version does not change from an expected one.
     * @retval false otherwise.
     */
    [[nodiscard]]
    auto
    ImmediateVerify(                             //
        const uint32_t mask = kNoMask) noexcept  //
        -> bool
    {
      if (has_lock_) [[unlikely]] {
        dest_->UnlockS();
        has_lock_ = false;
        return true;
      }

      // verify using the optimistic read procedure
      std::atomic_thread_fence(kAcquire);
      const auto expected = ver_;
      const auto cur = dest_->LockWord().load(kAcquire);
      ver_ = static_cast<uint32_t>(cur);
      return ((ver_ ^ expected) & mask) == 0 && (cur & kXLock) == kNoLocks;
    }

    /**
     * @brief Get a shared lock if a given version is the same as the current one.
     *
     * @param mask A bitmask for representing bits to be verified.
     * @retval A guard instance if the lock is acquired.
     * @retval An empty guard instance otherwise.
     * @note This function does not give up acquiring a lock and continues with
     * spinlock and back-off.
     */
    [[nodiscard]]
    auto TryLockS(                         //
        uint32_t mask = kNoMask) noexcept  //
        -> SGuard;

    /**
     * @brief Get an SIX lock if a given version is the same as the current one.
     *
     * @param mask A bitmask for representing bits to be verified.
     * @retval A guard instance if the lock is acquired.
     * @retval An empty guard instance otherwise.
     */
    [[nodiscard]]
    auto TryLockSIX(                       //
        uint32_t mask = kNoMask) noexcept  //
        -> SIXGuard;

    /**
     * @brief Get an X lock if a given version is the same as the current one.
     *
     * @param mask A bitmask for representing bits to be verified.
     * @retval A guard instance if the lock is acquired.
     * @retval An empty guard instance otherwise.
     */
    [[nodiscard]]
    auto TryLockX(                         //
        uint32_t mask = kNoMask) noexcept  //
        -> XGuard;

   private:
    /*########################################################################*
     * Internal utilities
     *########################################################################*/

    /**
     * @brief Acquire a shared lock or wait for another thread to acquire it.
     *
     * @note Only one thread per lock word acquires a shared lock, and the other
     * threads continue with optimistic reads after the shared lock is acquired.
     */
    void FallBackToSLock() noexcept;

    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The address of a target lock.
    OptimisticLock* dest_{};

    /// @brief The number of retries for version verification.
    size_t retry_num_{};

    /// @brief A version when creating this guard.
    uint32_t ver_{};

    /// @brief A flag indicating whether this instance is holding a lock.
    bool has_lock_{};
  };

 private:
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
   * @param ver A desired version after unlocking.
   * @note If a thread calls this function without acquiring an X lock, it will
   * corrupt an internal lock state.
   */
  void
  UnlockX(  //
      const uint64_t ver) noexcept
  {
    assert((LockWord().load(kRelaxed) & kAllLockMask) == kXLock);
    LockWord().store(ver, kRelease);
  }

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A lock state representing no locks.
  static constexpr uint64_t kNoLocks = 0b000UL;

  /// @brief A lock state representing a shared lock.
  static constexpr uint64_t kSLock = 1UL << 32UL;

  /// @brief A lock state representing a shared-with-intent-exclusive lock.
  static constexpr uint64_t kSIXLock = 1UL << 62UL;

  /// @brief A lock state representing an exclusive lock.
  static constexpr uint64_t kXLock = 1UL << 63UL;

  /// @brief A bit mask for extracting version values.
  static constexpr uint64_t kVersionMask = kSLock - 1UL;

  /// @brief A bit mask for extracting an SIX/X-lock state and the S-lock counter.
  static constexpr uint64_t kAllLockMask = ~0UL ^ kVersionMask;

  /// @brief A bit mask for extracting X and SIX states.
  static constexpr uint64_t kXMask = kXLock | kSIXLock;

  /// @brief A bit mask for extracting an S-lock state.
  static constexpr uint64_t kSMask = kAllLockMask ^ kXMask;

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

static_assert(Lockable<OptimisticLock>);
static_assert(PessimisticallyLockable<OptimisticLock>);
static_assert(OptimisticallyLockable<OptimisticLock>);
static_assert(HybridLockable<OptimisticLock>);
static_assert(std::is_trivially_default_constructible_v<OptimisticLock>);
static_assert(std::is_trivially_destructible_v<OptimisticLock>);
static_assert(sizeof(OptimisticLock::OptGuard) <= 32);

}  // namespace dbgroup::lock

#endif  // CPP_UTILITY_DBGROUP_LOCK_OPTIMISTIC_LOCK_HPP_
